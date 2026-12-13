.PHONY: build clean

build:
	@mkdir -p build
	@python3 ../../../ci/verify.py example-workspace
	GOWORK="$(CURDIR)/build/go.work" go build -buildmode=plugin -o build/$(notdir $(CURDIR)).so .

clean:
	rm -rf build
