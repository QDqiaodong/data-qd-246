from pathlib import Path
from tempfile import TemporaryDirectory

from read_repair import QuorumUnavailable, Reader, Record, Replica


def main():
    with TemporaryDirectory() as tmp:
        a, b, c = [Replica(name, Path(tmp) / f"{name}.db") for name in "abc"]
        a.put("index", Record(4, b"blue"))
        b.put("index", Record(2, b"gray"))
        reader = Reader([a, b, c], 2)
        result = reader.get("index")
        reopened = Replica("b", b.path).read("index")
        assert result.repaired == ("b", "c") and reopened == result.record == c.read("index")
        print(f"读到版本 {result.record.version}；修复 {','.join(result.repaired)}；重开 b 后为 {reopened.version}")
        b.available = c.available = False
        try:
            reader.get("index")
        except QuorumUnavailable as error:
            assert (error.observed, error.required) == (1, 2)
            print(f"副本不足 → 拒绝读取：{error}")
        else:
            raise AssertionError("read should have failed")


if __name__ == "__main__":
    main()
