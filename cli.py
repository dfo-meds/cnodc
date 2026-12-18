import pathlib
import sys

sys.path.append(str(pathlib.Path(__file__).parent / "src"))


if __name__ == "__main__":
    from pipeman.__main__ import run
    run()
