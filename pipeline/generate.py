"""Synthetic source system: the monthly extracts of an Indian retail lender.

Writes one folder per month to data/landing/YYYY-MM/ with three files:

  borrowers.csv   CDC extract: new borrowers, plus borrowers whose details changed
  loans.csv       loans originated in the month (the first month carries the whole back book)
  servicing.csv   month-end loan tape: every active loan with EMI due, amount paid,
                  outstanding principal and days past due (DPD)

Real extracts are messy, so this one is too. It injects duplicates, blank keys,
out-of-range values, bad dates, orphan rows, a re-sent file and a schema change,
so the pipeline has real problems to catch. Everything is seeded: the same seed
always produces the same files.
"""
from __future__ import annotations

import calendar
import csv
import math
import random
import shutil
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

PRODUCTS = {
    # amount range (INR), annual rate range (%), tenure range (months), mix share, risk multiplier
    "Home Loan": dict(amount=(1_500_000, 12_000_000), rate=(8.3, 9.8), tenure=(180, 300), share=0.35, risk=0.6),
    "Loan Against Property": dict(amount=(1_000_000, 8_000_000), rate=(9.5, 12.0), tenure=(120, 180), share=0.15, risk=1.0),
    "Auto Loan": dict(amount=(400_000, 1_500_000), rate=(8.8, 11.5), tenure=(36, 84), share=0.25, risk=1.1),
    "Personal Loan": dict(amount=(100_000, 1_000_000), rate=(11.0, 20.0), tenure=(12, 60), share=0.25, risk=3.0),
}
LOCATIONS = {
    "Gujarat": ["Ahmedabad", "Surat", "Vadodara", "Rajkot"],
    "Maharashtra": ["Mumbai", "Pune", "Nagpur"],
    "Karnataka": ["Bengaluru", "Mysuru"],
    "Tamil Nadu": ["Chennai", "Coimbatore"],
    "Telangana": ["Hyderabad"],
    "Delhi": ["New Delhi"],
    "Rajasthan": ["Jaipur", "Udaipur"],
    "West Bengal": ["Kolkata"],
    "Uttar Pradesh": ["Lucknow", "Noida"],
}
EMPLOYMENT = ["Salaried", "Self-Employed", "Business Owner"]

BORROWER_COLS = ["borrower_id", "city", "state", "employment_type", "annual_income", "credit_score", "updated_at"]
LOAN_COLS = ["loan_id", "borrower_id", "product", "sanction_amount", "interest_rate", "tenure_months",
             "origination_date", "branch_state"]
SERVICING_COLS = ["as_of_month", "loan_id", "emi_due", "amount_paid", "outstanding_principal", "days_past_due"]

# Chance that a loan with k unpaid instalments (k >= 2) clears all arrears / pays one instalment this month
CURE = {2: (0.50, 0.30), 3: (0.35, 0.30), 4: (0.12, 0.18)}
CURE_DEEP = (0.04, 0.08)
EMI_DAY = 5  # every EMI falls due on the 5th


@dataclass
class Borrower:
    borrower_id: str
    city: str
    state: str
    employment_type: str
    annual_income: float
    credit_score: int
    updated_at: date

    def row(self) -> dict:
        return {
            "borrower_id": self.borrower_id, "city": self.city, "state": self.state,
            "employment_type": self.employment_type, "annual_income": f"{self.annual_income:.2f}",
            "credit_score": str(self.credit_score), "updated_at": self.updated_at.isoformat(),
        }


@dataclass
class Loan:
    loan_id: str
    borrower: Borrower
    product: str
    amount: float
    rate: float
    tenure: int
    orig_date: date
    branch_state: str
    emi: float
    outstanding: float
    unpaid: int = 0          # instalments due and not yet paid
    paid_count: int = 0      # instalments paid so far
    closed: bool = False

    def row(self) -> dict:
        return {
            "loan_id": self.loan_id, "borrower_id": self.borrower.borrower_id, "product": self.product,
            "sanction_amount": f"{self.amount:.2f}", "interest_rate": f"{self.rate:.2f}",
            "tenure_months": str(self.tenure), "origination_date": self.orig_date.isoformat(),
            "branch_state": self.branch_state,
        }


def month_end(y: int, m: int) -> date:
    return date(y, m, calendar.monthrange(y, m)[1])


def add_months(y: int, m: int, n: int) -> tuple[int, int]:
    idx = y * 12 + (m - 1) + n
    return idx // 12, idx % 12 + 1


def emi_for(principal: float, annual_rate: float, months: int) -> float:
    r = annual_rate / 1200
    return principal * r * (1 + r) ** months / ((1 + r) ** months - 1)


def balance_after(principal: float, annual_rate: float, emi: float, k: int) -> float:
    r = annual_rate / 1200
    return max(principal * (1 + r) ** k - emi * ((1 + r) ** k - 1) / r, 0.0)


def months_between(d1: date, d2: date) -> int:
    return (d2.year - d1.year) * 12 + (d2.month - d1.month)


class SourceSystem:
    def __init__(self, seed: int, first_period: str):
        self.rng = random.Random(seed)
        self.y0, self.m0 = (int(x) for x in first_period.split("-"))
        self.borrowers: list[Borrower] = []
        self.loans: list[Loan] = []
        self._next_b = 1
        self._next_l = 1

    # ---------- entity factories ----------
    def new_borrower(self, as_of: date) -> Borrower:
        rng = self.rng
        state = rng.choices(list(LOCATIONS), weights=[18, 20, 12, 10, 9, 9, 8, 7, 7])[0]
        emp = rng.choices(EMPLOYMENT, weights=[62, 25, 13])[0]
        income = round(rng.lognormvariate(math.log(900_000), 0.55), -3)
        score = int(min(900, max(300, rng.gauss(735, 55))))
        b = Borrower(f"B{self._next_b:06d}", rng.choice(LOCATIONS[state]), state, emp, max(income, 180_000), score, as_of)
        self._next_b += 1
        self.borrowers.append(b)
        return b

    def new_loan(self, borrower: Borrower, orig: date) -> Loan:
        rng = self.rng
        product = rng.choices(list(PRODUCTS), weights=[p["share"] for p in PRODUCTS.values()])[0]
        p = PRODUCTS[product]
        amount = round(rng.uniform(*p["amount"]), -3)
        rate = round(rng.uniform(*p["rate"]), 2)
        tenure = rng.randrange(p["tenure"][0], p["tenure"][1] + 1, 12 if p["tenure"][1] >= 120 else 6)
        emi = emi_for(amount, rate, tenure)
        loan = Loan(f"LN{self._next_l:07d}", borrower, product, amount, rate, tenure, orig,
                    borrower.state, emi, amount)
        self._next_l += 1
        self.loans.append(loan)
        return loan

    def p_miss(self, loan: Loan) -> float:
        score_factor = math.exp((700 - loan.borrower.credit_score) / 80)
        return min(0.35, 0.013 * PRODUCTS[loan.product]["risk"] * score_factor)

    # ---------- monthly simulation ----------
    def back_book(self, n: int, start: date) -> None:
        rng = self.rng
        for _ in range(n):
            while True:
                orig = start - timedelta(days=rng.randint(20, 5 * 365))
                b_date = orig - timedelta(days=rng.randint(0, 30))
                borrower = self.new_borrower(b_date) if not self.borrowers or rng.random() > 0.08 \
                    else rng.choice(self.borrowers)
                loan = self.new_loan(borrower, orig)
                elapsed = months_between(orig, start) - 1  # instalments already fallen due
                if elapsed < loan.tenure - 1:
                    break
                self.loans.pop()  # matured before the window: try again
            risk = PRODUCTS[loan.product]["risk"]
            delinquent = rng.choices([0, 1, 2, 3, 4, 5, 6],
                                     weights=[920] + [w * risk for w in (30, 15, 10, 8, 9, 8)])[0]
            delinquent = min(delinquent, max(elapsed, 0))
            loan.paid_count = max(elapsed - delinquent, 0)
            loan.unpaid = delinquent
            loan.outstanding = balance_after(loan.amount, loan.rate, loan.emi, loan.paid_count)

    def service(self, loan: Loan, y: int, m: int, p_end: date) -> dict | None:
        """Advance one loan by one month and return its tape row (None if not on the tape)."""
        rng = self.rng
        if loan.closed or loan.orig_date > p_end:
            return None
        emi_due = 0.0
        paid = 0
        if months_between(loan.orig_date, p_end) >= 1:  # first EMI falls due the month after origination
            emi_due = loan.emi
            loan.unpaid += 1
            if loan.unpaid == 1:
                paid = 0 if rng.random() < self.p_miss(loan) else 1
            else:
                cure, one = CURE.get(loan.unpaid, CURE_DEEP)
                roll = rng.random()
                paid = loan.unpaid if roll < cure else (1 if roll < cure + one else 0)
            r = loan.rate / 1200
            for _ in range(paid):
                interest = loan.outstanding * r
                loan.outstanding = max(loan.outstanding - (loan.emi - interest), 0.0)
            loan.unpaid -= paid
            loan.paid_count += paid
        amount_paid = paid * loan.emi
        dpd = 0
        if loan.unpaid:
            oy, om = add_months(y, m, -(loan.unpaid - 1))
            dpd = (p_end - date(oy, om, EMI_DAY)).days
        if loan.outstanding < 1 or loan.paid_count >= loan.tenure:
            loan.outstanding = 0.0
            loan.closed = True
        return {
            "as_of_month": f"{y:04d}-{m:02d}", "loan_id": loan.loan_id, "emi_due": f"{emi_due:.2f}",
            "amount_paid": f"{amount_paid:.2f}", "outstanding_principal": f"{loan.outstanding:.2f}",
            "days_past_due": str(dpd),
        }

    def change_borrowers(self, share: float, y: int, m: int, exclude: set[str]) -> list[Borrower]:
        rng = self.rng
        changed = []
        pool = [b for b in self.borrowers if b.borrower_id not in exclude]
        for b in rng.sample(pool, int(len(pool) * share)):
            kind = rng.choices(["move", "income", "score", "job"], weights=[25, 30, 35, 10])[0]
            if kind == "move":
                b.state = rng.choice(list(LOCATIONS))
                b.city = rng.choice(LOCATIONS[b.state])
            elif kind == "income":
                b.annual_income = round(b.annual_income * rng.uniform(1.05, 1.25), -3)
            elif kind == "score":
                b.credit_score = int(min(900, max(300, b.credit_score + rng.randint(-80, 60))))
            else:
                b.employment_type = rng.choice([e for e in EMPLOYMENT if e != b.employment_type])
            b.updated_at = date(y, m, rng.randint(1, calendar.monthrange(y, m)[1]))
            changed.append(b)
        return changed


# ---------- dirty data ----------
def dirty_borrowers(rows: list[dict], rng: random.Random) -> list[dict]:
    out = []
    for row in rows:
        r = dict(row)
        roll = rng.random()
        if roll < 0.003:
            r["credit_score"] = rng.choice(["999", "120", ""])
        elif roll < 0.005:
            r["state"] = ""
        out.append(r)
        if rng.random() < 0.004:  # the same borrower twice in one extract, older version second
            older = dict(r)
            older["updated_at"] = (date.fromisoformat(r["updated_at"]) - timedelta(days=rng.randint(5, 60))).isoformat()
            older["annual_income"] = f"{float(r['annual_income']) * 0.9:.2f}"
            out.append(older)
    return out


def dirty_loans(rows: list[dict], rng: random.Random) -> list[dict]:
    out = []
    for row in rows:
        r = dict(row)
        roll = rng.random()
        if roll < 0.003:
            r["interest_rate"] = rng.choice(["0", "85.50"])
        elif roll < 0.005:
            r["borrower_id"] = ""
        elif roll < 0.007:
            r["origination_date"] = rng.choice(["2025-13-01", "31/02/2025"])
        out.append(r)
    return out


def dirty_servicing(rows: list[dict], rng: random.Random, period: str) -> list[dict]:
    out = []
    for row in rows:
        r = dict(row)
        roll = rng.random()
        if roll < 0.001:
            r["loan_id"] = ""
        elif roll < 0.002:
            r["amount_paid"] = f"-{r['amount_paid']}" if float(r["amount_paid"]) > 0 else "-1500.00"
        elif roll < 0.003:
            r["days_past_due"] = "NA"
        out.append(r)
        if rng.random() < 0.003:  # extract job emitted the row twice
            out.append(dict(r))
    for i in range(3):  # rows for loans the loan master has never heard of
        out.append({"as_of_month": period, "loan_id": f"LN9{rng.randint(0, 999999):06d}", "emi_due": "12500.00",
                    "amount_paid": "12500.00", "outstanding_principal": "480000.00", "days_past_due": "0"})
    rng.shuffle(out)
    return out


def write_csv(path: Path, cols: list[str], rows: list[dict]) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def generate(landing_dir: Path, first_period: str = "2025-04", periods: int = 12, back_book: int = 4000,
             new_per_month: tuple[int, int] = (250, 350), seed: int = 42,
             resend_at: int = 4, drift_at: int = 6) -> list[str]:
    """Write `periods` monthly extracts to landing_dir. Returns the period names written."""
    landing_dir = Path(landing_dir)
    if landing_dir.exists():
        shutil.rmtree(landing_dir)
    landing_dir.mkdir(parents=True)
    src = SourceSystem(seed, first_period)
    dirty_rng = random.Random(seed + 1)
    written = []
    for i in range(periods):
        y, m = add_months(src.y0, src.m0, i)
        period = f"{y:04d}-{m:02d}"
        p_start, p_end = date(y, m, 1), month_end(y, m)
        n_b, n_l = len(src.borrowers), len(src.loans)

        if i == 0:
            src.back_book(back_book, p_start)
        changed = src.change_borrowers(0.025, y, m, exclude=set()) if i > 0 else []
        for _ in range(src.rng.randint(*new_per_month)):
            orig = date(y, m, src.rng.randint(1, p_end.day))
            if src.rng.random() < 0.12:
                borrower = src.rng.choice(src.borrowers)
            else:
                borrower = src.new_borrower(orig - timedelta(days=src.rng.randint(0, orig.day - 1)))
            src.new_loan(borrower, orig)

        new_borrowers = src.borrowers[n_b:]
        changed_ids = {b.borrower_id for b in new_borrowers}
        borrower_rows = [b.row() for b in new_borrowers] + [b.row() for b in changed if b.borrower_id not in changed_ids]
        loan_rows = [ln.row() for ln in src.loans[n_l:]]
        tape = [r for r in (src.service(ln, y, m, p_end) for ln in src.loans) if r]

        folder = landing_dir / period
        folder.mkdir()
        write_csv(folder / "borrowers.csv", BORROWER_COLS, dirty_borrowers(borrower_rows, dirty_rng))
        write_csv(folder / "loans.csv", LOAN_COLS, dirty_loans(loan_rows, dirty_rng))
        tape_rows = dirty_servicing(tape, dirty_rng, period)
        if i == drift_at:
            # source team added a column and reordered the file without telling anyone
            for r in tape_rows:
                r["collection_agent"] = dirty_rng.choice(["In-house", "Agency A", "Agency B", ""])
            cols = ["loan_id", "as_of_month", "days_past_due", "emi_due", "amount_paid",
                    "outstanding_principal", "collection_agent"]
            write_csv(folder / "servicing.csv", cols, tape_rows)
        else:
            write_csv(folder / "servicing.csv", SERVICING_COLS, tape_rows)
        if i == resend_at:
            # the same file delivered twice under another name
            shutil.copyfile(folder / "servicing.csv", folder / "servicing_resend.csv")
        written.append(period)
    return written
