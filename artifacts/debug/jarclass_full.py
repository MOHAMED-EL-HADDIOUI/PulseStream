"""List AvroKryoSerializerUtils* entries in the jar and decode each class's methods
with access flags (public/private/static), so we can see the real entry points."""
import struct
import sys
import zipfile

CONSTANT_TAGS = {1: "utf8", 3: "int", 4: "float", 5: "long", 6: "double",
                 7: "class", 8: "string", 9: "fieldref", 10: "methodref",
                 11: "ifacemethodref", 12: "nameandtype", 15: "methodhandle",
                 16: "methodtype", 17: "dynamic", 18: "invokedynamic",
                 19: "module", 20: "package"}

FLAG_BITS = [(0x0001, "public"), (0x0002, "private"), (0x0004, "protected"),
             (0x0008, "static"), (0x0010, "final"), (0x0040, "bridge"),
             (0x0080, "varargs"), (0x0100, "native"), (0x0400, "abstract"),
             (0x1000, "synthetic")]

def parse(data):
    assert data[:4] == b"\xca\xfe\xba\xbe"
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
            raise ValueError(f"unknown tag {tag}")
        i += 1
    def utf(idx):
        k, v = pool[idx]
        assert k == "utf8", (k, v)
        return v
    def cls(idx):
        k, v = pool[idx]
        assert k == "class"
        return utf(struct.unpack(">H", v)[0])
    # after cp: access_flags, this_class, super_class, interfaces
    off += 2 + 2 + 2
    (iface_count,) = struct.unpack(">H", data[off:off+2]); off += 2 + 2 * iface_count
    (field_count,) = struct.unpack(">H", data[off:off+2]); off += 2
    for _ in range(field_count):
        off += 6
        (attrs,) = struct.unpack(">H", data[off:off+2]); off += 2
        for _ in range(attrs):
            off += 2
            (alen,) = struct.unpack(">I", data[off:off+4]); off += 4 + alen
    (method_count,) = struct.unpack(">H", data[off:off+2]); off += 2
    methods = []
    for _ in range(method_count):
        (flags, name_idx, desc_idx, attrs) = struct.unpack(">HHHH", data[off:off+8]); off += 8
        for _ in range(attrs):
            off += 2
            (alen,) = struct.unpack(">I", data[off:off+4]); off += 4 + alen
        flagnames = [n for b, n in FLAG_BITS if flags & b]
        methods.append((flagnames, utf(name_idx), utf(desc_idx)))
    return methods

jar_path = sys.argv[1]
prefix = sys.argv[2]
with zipfile.ZipFile(jar_path) as z:
    hits = [n for n in z.namelist() if prefix in n and n.endswith(".class")]
    print("ENTRIES:", hits)
    for entry in hits:
        print(f"\n=== {entry} ===")
        for flagnames, name, desc in parse(z.read(entry)):
            print(f"  {' '.join(flagnames):28s} {name}{desc}")
