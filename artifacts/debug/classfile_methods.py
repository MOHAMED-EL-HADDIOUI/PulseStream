"""Extract method/field names from the constant pool of .class files."""
import struct
import sys
from pathlib import Path

CONSTANT_TAGS = {1: "utf8", 3: "int", 4: "float", 5: "long", 6: "double",
                 7: "class", 8: "string", 9: "fieldref", 10: "methodref",
                 11: "ifacemethodref", 12: "nameandtype", 15: "methodhandle",
                 16: "methodtype", 17: "dynamic", 18: "invokedynamic",
                 19: "module", 20: "package"}

def parse(path):
    data = Path(path).read_bytes()
    assert data[:4] == b"\xca\xfe\xba\xbe", "not a class file"
    minor, major, cp_count = struct.unpack(">HHH", data[4:10])
    off = 10
    pool = [None]
    i = 1
    while i < cp_count:
        tag = data[off]; off += 1
        kind = CONSTANT_TAGS.get(tag, tag)
        if kind == "utf8":
            (length,) = struct.unpack(">H", data[off:off+2]); off += 2
            pool.append(("utf8", data[off:off+length].decode("utf-8", "replace"))); off += length
        elif kind in ("int", "float"):
            pool.append((kind, data[off:off+4])); off += 4
        elif kind in ("long", "double"):
            pool.append((kind, data[off:off+8])); off += 8; i += 1; pool.append(None)
        elif kind == "class" or kind == "string" or kind == "methodtype" or kind == "module" or kind == "package":
            pool.append((kind, data[off:off+2])); off += 2
        elif kind in ("fieldref", "methodref", "ifacemethodref", "nameandtype", "dynamic", "invokedynamic"):
            pool.append((kind, data[off:off+4])); off += 4
        elif kind == "methodhandle":
            pool.append((kind, data[off:off+3])); off += 3
        else:
            raise ValueError(f"unknown tag {tag} at cp index {i}")
        i += 1
    return pool

def utf8s(pool):
    return [v for k, v in pool if k == "utf8"]

for p in sys.argv[1:]:
    print(f"=== {p} ===")
    try:
        pool = parse(p)
    except Exception as e:
        print("  ERROR:", e); continue
    names = utf8s(pool)
    # method/field-like identifiers: printable, no '/', no ';', no '('
    idents = [n for n in names if n and n.isascii() and all(c.isalnum() or c in "_<>$" for c in n)]
    sigs = [n for n in names if n and n.startswith("(")]
    print("  IDENTIFIERS:", idents)
    print("  SIGNATURES:", sigs)
