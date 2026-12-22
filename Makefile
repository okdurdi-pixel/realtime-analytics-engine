.PHONY: test demo bench lint
test:
	python3 -m unittest discover -s tests -v
demo:
	python3 demo.py
bench:
	python3 benchmarks/bench.py
lint:
	ruff check . 2>/dev/null || python3 -m py_compile demo.py src/*/*.py tests/*.py
