# Submission

## How to run

From the repository root in WSL, with the assignment virtual environment active:

```bash
python orders_lakehouse.py
```

## Question 1: snapshots and operations

The six snapshots are `6251378302739031658` (initial insert), `1451743115721015101` (first MERGE), `4817161289505355676` (second MERGE), `6228155023826658344` (payment-method insert), `340252403338749020` (insert using the new partition spec), and `9012999196653871325` (invalid-order insert). Rollback created no snapshot; it restored the `main` reference to `340252403338749020`, leaving the invalid-load snapshot in the history but outside the current table state.

## Question 2: partition spec IDs

The original files have `spec_id` 0, and the file written after partition evolution has `spec_id` 1. Iceberg keeps existing files under their original spec and applies the new spec only to future writes, so changing the partition layout does not require rewriting old data files.
