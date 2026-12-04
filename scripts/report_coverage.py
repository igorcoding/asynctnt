from pathlib import Path

from coverage import Coverage


def main():
    coverage = Coverage()
    coverage.load()
    # Reading protocol.c first lets the Cython plugin locate every included .pyx.
    module = str(Path("asynctnt/iproto/protocol.pyx").resolve())
    sources = sorted(
        coverage.get_data().measured_files(), key=lambda path: path != module
    )
    coverage.report(sources, show_missing=True)
    coverage.html_report(sources)


if __name__ == "__main__":
    main()
