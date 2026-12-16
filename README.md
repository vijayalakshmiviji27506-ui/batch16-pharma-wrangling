

Loads ERP orders, field sales adjustments and the drug price list, quarantines
bad rows, applies business rules and writes three tables.

## Run (SQLite, no database server needed)

    python -m venv .venv
    # Windows:      .venv\Scripts\activate
    # macOS/Linux:  source .venv/bin/activate
    pip install -r requirements.txt
    cp config/settings.example.ini config/settings.ini   # Windows: copy
    python src/wrangle_pharma_sales.py
    

## PostgreSQL

Create the database, set `engine = postgresql` and your credentials in
`config/settings.ini`, then run the same commands.

## Results with the sample data

| Stage | Rows |
|---|---|
| ERP input | 9 |
| After deduplication | 8 |
| Quarantined | 3 |
| Cancelled | 1 |
| Billable | 4 |
| Territory summary | 3 |

## Choices that differ from or add to the specification

- Dates are parsed with two explicit formats. The suggested
  `format='mixed', dayfirst=True` reads `2026-12-01` as 12 January.
- `engine` setting added to switch between SQLite and PostgreSQL.
- Rebates below 0 are raised to 0.
- A fourth quarantine reason catches missing names, territories or order IDs,
  unreadable dates and fractional quantities.
- The example config holds a placeholder password.