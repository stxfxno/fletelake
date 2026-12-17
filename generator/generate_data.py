"""Genera datos sintéticos de una empresa de transporte de carga (capa Bronze).

Uso:
    python -m generator.generate_data --scale 1.0 --out data/bronze

--scale 1.0 genera ~1M filas en total; usa 0.2 en laptops con poca RAM.
Entre el 3% y el 5% de las filas trae errores a propósito para probar la capa Silver.
"""

from __future__ import annotations

import argparse
import json
from datetime import date, datetime
from pathlib import Path

import numpy as np
import pandas as pd
from faker import Faker

SEED = 42
START = datetime(2026, 1, 1)
DAYS = 365

CIUDADES = [
    "Lima",
    "Callao",
    "Arequipa",
    "Trujillo",
    "Chiclayo",
    "Piura",
    "Cusco",
    "Huancayo",
    "Ica",
    "Tacna",
    "Puno",
    "Cajamarca",
    "Ayacucho",
    "Tumbes",
]
MARCAS = ["Volvo", "Scania", "Mercedes-Benz", "Freightliner", "International", "Hino"]
TIPOS_GASTO = ["peaje", "viaticos", "reparacion", "llantas", "lavado"]


def _ensure(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    return path


def gen_camiones(fake: Faker, rng: np.random.Generator, n: int = 50) -> pd.DataFrame:
    df = pd.DataFrame(
        {
            "camion_id": [f"C{i:03d}" for i in range(1, n + 1)],
            "placa": [fake.unique.bothify("???-###").upper() for _ in range(n)],
            "marca": rng.choice(MARCAS, n),
            "capacidad_t": rng.choice([15, 20, 25, 30, 35], n),
            "anio": rng.integers(2012, 2026, n),
        }
    )
    # Error: 2 placas duplicadas
    df.loc[n - 1, "placa"] = df.loc[0, "placa"]
    df.loc[n - 2, "placa"] = df.loc[1, "placa"]
    return df


def gen_rutas(rng: np.random.Generator, n: int = 40) -> pd.DataFrame:
    pares = set()
    while len(pares) < n:
        o, d = rng.choice(CIUDADES, 2, replace=False)
        pares.add((str(o), str(d)))
    pares = sorted(pares)
    km = rng.integers(80, 1600, n).astype("float")
    km[rng.choice(n, 2, replace=False)] = np.nan  # Error: km nulos
    return pd.DataFrame(
        {
            "ruta_id": [f"R{i:03d}" for i in range(1, n + 1)],
            "origen": [p[0] for p in pares],
            "destino": [p[1] for p in pares],
            "km": km,
        }
    )


def gen_viajes(rng, camiones, rutas, n) -> pd.DataFrame:
    salida = START + pd.to_timedelta(rng.integers(0, DAYS * 24 * 60, n), unit="m")
    duracion_h = rng.uniform(3, 40, n)
    llegada = salida + pd.to_timedelta(duracion_h, unit="h")
    df = pd.DataFrame(
        {
            "viaje_id": [f"V{i:07d}" for i in range(1, n + 1)],
            "camion_id": rng.choice(camiones["camion_id"], n),
            "ruta_id": rng.choice(rutas["ruta_id"], n),
            "fecha_salida": salida,
            "fecha_llegada": llegada,
            "carga_t": rng.uniform(5, 35, n).round(2),
            "tarifa_pen": rng.uniform(1500, 18000, n).round(2),
        }
    )
    # Error: llegada antes de la salida (~1%)
    bad = rng.choice(n, int(n * 0.01), replace=False)
    df.loc[bad, "fecha_llegada"] = df.loc[bad, "fecha_salida"] - pd.Timedelta(hours=5)
    # Error: duplicados exactos (~1.5%)
    dups = df.sample(frac=0.015, random_state=SEED)
    df = pd.concat([df, dups], ignore_index=True)
    return df.sample(frac=1, random_state=SEED).reset_index(drop=True)


def gen_gastos(rng, viajes, n) -> pd.DataFrame:
    base = viajes.drop_duplicates("viaje_id")
    idx = rng.integers(0, len(base), n)
    fechas = pd.to_datetime(base["fecha_salida"].values[idx]).date
    df = pd.DataFrame(
        {
            "gasto_id": [f"G{i:07d}" for i in range(1, n + 1)],
            "viaje_id": base["viaje_id"].values[idx],
            "tipo": rng.choice(TIPOS_GASTO, n, p=[0.45, 0.30, 0.10, 0.08, 0.07]),
            "monto_pen": rng.gamma(2.0, 60.0, n).round(2),
            "fecha": [d.isoformat() for d in fechas],
        }
    )
    # Error: montos negativos (~1.5%)
    neg = rng.choice(n, int(n * 0.015), replace=False)
    df.loc[neg, "monto_pen"] = -df.loc[neg, "monto_pen"]
    # Error: fechas en formato texto libre (~1.5%)
    txt = rng.choice(n, int(n * 0.015), replace=False)
    df.loc[txt, "fecha"] = [date.fromisoformat(f).strftime("%d de %B %Y") for f in df.loc[txt, "fecha"]]
    return df


def gen_combustible(rng, camiones, rutas, viajes) -> pd.DataFrame:
    """El combustible sale de los km reales: galones = km / rendimiento del camión.

    Cada camión tiene su rendimiento (5.5 a 8 km/galón) con ~5% de ruido mensual,
    y 3 camiones tienen un mes con una caída de 25% para que aparezcan alertas.
    """
    base = viajes.drop_duplicates("viaje_id").merge(rutas[["ruta_id", "km"]], on="ruta_id")
    base["mes"] = pd.to_datetime(base["fecha_salida"]).dt.to_period("M")
    km_mes = base.groupby(["camion_id", "mes"], as_index=False)["km"].sum()

    eficiencia = dict(zip(camiones["camion_id"], rng.uniform(5.5, 8.0, len(camiones)), strict=True))
    km_mes["kmg"] = km_mes["camion_id"].map(eficiencia) * rng.normal(1, 0.05, len(km_mes))
    caidas = rng.choice(len(km_mes), 3, replace=False)
    km_mes.loc[caidas, "kmg"] *= 0.75
    km_mes["galones_mes"] = km_mes["km"] / km_mes["kmg"]

    filas = []
    for row in km_mes.itertuples():
        n_cargas = max(1, int(round(row.galones_mes / 60)))
        partes = rng.dirichlet(np.ones(n_cargas)) * row.galones_mes
        dias = rng.integers(1, row.mes.days_in_month + 1, n_cargas)
        for gal, dia in zip(partes, dias, strict=True):
            fecha = row.mes.to_timestamp().replace(day=int(dia)).date().isoformat()
            filas.append((row.camion_id, fecha, round(gal, 2)))
    n = len(filas)
    df = pd.DataFrame(filas, columns=["camion_id", "fecha", "galones"])
    df.insert(0, "carga_id", [f"F{i:07d}" for i in range(1, n + 1)])
    df["precio_galon_pen"] = rng.normal(17.5, 0.8, n).round(2)
    # Error: galones en cero (~1.5%)
    zero = rng.choice(n, int(n * 0.015), replace=False)
    df.loc[zero, "galones"] = 0.0
    # Error: camiones inexistentes (~1%)
    ghost = rng.choice(n, int(n * 0.01), replace=False)
    df.loc[ghost, "camion_id"] = "C999"
    return df


def main(scale: float, out: str) -> None:
    rng = np.random.default_rng(SEED)
    fake = Faker("es_ES")
    Faker.seed(SEED)
    ingest = date.today().isoformat()
    root = Path(out)

    camiones = gen_camiones(fake, rng)
    rutas = gen_rutas(rng)
    viajes = gen_viajes(rng, camiones, rutas, int(150_000 * scale))
    gastos = gen_gastos(rng, viajes, int(500_000 * scale))
    combustible = gen_combustible(rng, camiones, rutas, viajes)

    tablas = {"camiones": camiones, "rutas": rutas, "viajes": viajes, "gastos": gastos}
    for name, df in tablas.items():
        folder = _ensure(root / name / f"ingest_date={ingest}")
        df.to_csv(folder / f"{name}.csv", index=False)

    # Combustible llega como JSON Lines, como si viniera de una API de grifos
    folder = _ensure(root / "combustible" / f"ingest_date={ingest}")
    with open(folder / "combustible.jsonl", "w", encoding="utf-8") as fh:
        for rec in combustible.to_dict(orient="records"):
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")

    total = sum(len(df) for df in tablas.values()) + len(combustible)
    print(f"Bronze listo en {root} ({total:,} filas, ingesta {ingest})")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", type=float, default=1.0)
    parser.add_argument("--out", default="data/bronze")
    args = parser.parse_args()
    main(args.scale, args.out)
