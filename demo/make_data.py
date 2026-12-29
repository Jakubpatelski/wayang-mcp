"""Write invented demo data: python make_data.py [number_of_employees] [output_folder]"""
import csv
import os
import random
import sys

n = int(sys.argv[1]) if len(sys.argv) > 1 else 2000
out = sys.argv[2] if len(sys.argv) > 2 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
os.makedirs(out, exist_ok=True)
random.seed(7)
DEPTS = [("D1", "Engineering", 62000), ("D2", "Sales", 48000), ("D3", "Support", 39000), ("D4", "Finance", 55000)]
CITIES = ["Copenhagen", "Aarhus", "Odense"]

with open(os.path.join(out, "departments.csv"), "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["id", "name", "budget"])
    for i, (d, name, base) in enumerate(DEPTS):
        w.writerow([d, name, (i + 1) * 1_000_000])
    w.writerow(["D5", "Legal", 700_000])

with open(os.path.join(out, "employees.csv"), "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["id", "name", "department_id", "city", "hire_year", "salary"])
    for i in range(n):
        d, _, base = random.choice(DEPTS)
        # a few salaries are missing, as in real files
        salary = "" if random.random() < 0.02 else int(random.gauss(base, 6000))
        w.writerow([f"E{i}", f"Person, {i}", d, random.choice(CITIES), random.randint(2010, 2026), salary])
    for i in range(3):  # a group small enough to identify people
        w.writerow([f"L{i}", f"Lawyer, {i}", "D5", "Copenhagen", 2020, 80000 + i * 5000])
