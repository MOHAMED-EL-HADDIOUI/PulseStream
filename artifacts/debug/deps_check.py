"""Host dependency check for models.train."""
mods = ["pandas", "numpy", "sklearn", "mlflow", "joblib", "trino"]
for m in mods:
    try:
        mod = __import__(m)
        print(f"  {m:10s} OK  {getattr(mod, '__version__', '?')}")
    except ImportError as e:
        print(f"  {m:10s} MISSING ({e})")
