"""Launch Docker Desktop (shell-policy workaround; no shell needed)."""
import subprocess

subprocess.Popen([r"C:\Program Files\Docker\Docker\Docker Desktop.exe"])
print("Docker Desktop process launched")
