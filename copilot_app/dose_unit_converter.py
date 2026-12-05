"""Copilot Challenge Simple App: Clinical Infusion Rate & Dose Unit Converter."""

from __future__ import annotations

import argparse
from dataclasses import dataclass


@dataclass(frozen=True)
class InfusionResult:
    dose_mg_per_hr: float
    dose_mg_per_kg_hr: float
    rate_ml_per_hr: float


def convert_mg_to_mcg(mg: float) -> float:
    """Convert milligrams to micrograms."""
    if mg < 0:
        raise ValueError("Dose cannot be negative")
    return round(mg * 1000.0, 4)


def compute_infusion_rate(
    *,
    weight_kg: float,
    dose_mcg_kg_min: float,
    concentration_mg_ml: float,
) -> InfusionResult:
    """Compute pump rate (mL/hr) from weight, weight-based rate, and bag concentration."""
    if weight_kg <= 0:
        raise ValueError("weight_kg must be positive")
    if dose_mcg_kg_min < 0:
        raise ValueError("dose_mcg_kg_min must be non-negative")
    if concentration_mg_ml <= 0:
        raise ValueError("concentration_mg_ml must be positive")

    dose_mg_per_kg_hr = round((dose_mcg_kg_min * 60.0) / 1000.0, 4)
    dose_mg_per_hr = round(dose_mg_per_kg_hr * weight_kg, 4)
    rate_ml_per_hr = round(dose_mg_per_hr / concentration_mg_ml, 2)
    return InfusionResult(
        dose_mg_per_hr=dose_mg_per_hr,
        dose_mg_per_kg_hr=dose_mg_per_kg_hr,
        rate_ml_per_hr=rate_ml_per_hr,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Clinical IV infusion & dose unit converter")
    parser.add_argument("--weight-kg", type=float, required=True)
    parser.add_argument("--mcg-kg-min", type=float, required=True)
    parser.add_argument("--conc-mg-ml", type=float, required=True)
    args = parser.parse_args()
    res = compute_infusion_rate(
        weight_kg=args.weight_kg,
        dose_mcg_kg_min=args.mcg_kg_min,
        concentration_mg_ml=args.conc_mg_ml,
    )
    print(f"Rate: {res.rate_ml_per_hr} mL/hr ({res.dose_mg_per_hr} mg/hr, {res.dose_mg_per_kg_hr} mg/kg/hr)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
