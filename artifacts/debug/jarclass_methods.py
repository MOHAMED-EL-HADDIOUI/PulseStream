"""Parse a .class entry straight out of a jar and dump its constant pool names."""
import struct
import sys
import zipfile

CONSTANT_TAGS = {1: "utf8", 3: "int", 4: "float", 5: "long", 6: "double",
                 7: "class", 8: "string", 9: "fieldref", 10: "methodref",
                 11: "ifacemethodref", 12: "nameandtype", 15: "methodhandle",
                 16: "methodtype", 17: "dynamic", 18: "invokedynamic",
                 19: "module", 20: "package"}

def parse(data):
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
        elif kind in ("class", "string", "methodtype", "module", "package"):
            pool.append((kind, data[off:off+2])); off += 2
        elif kind in ("fieldref", "methodref", "ifacemethodref", "nameandtype", "dynamic", "invokedynamic"):
            pool.append((kind, data[off:off+4])); off += 4
        elif kind == "methodhandle":
            pool.append((kind, data[off:off+3])); off += 3
        else:
            raise ValueError(f"unknown tag {tag} at cp index {i}")
        i += 1
    return pool

jar_path = sys.argv[1]
entry = sys.argv[2]
with zipfile.ZipFile(jar_path) as z:
    data = z.read(entry)
pool = parse(data)
entries = [item for item in pool if item is not None]
names = [v for k, v in entries if k == "utf8"]
idents = [n for n in names if n and n.isascii() and all(c.isalnum() or c in "_<>$" for c in n)]
sigs = [n for n in names if n and n.startswith("(")]
print("IDENTIFIERS:")
for n in idents:
    print("  ", n)
print("SIGNATURES:")
for n in sigs:
    print("  ", n)
