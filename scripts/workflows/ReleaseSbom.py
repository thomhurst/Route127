"""Join the SBOMs of the architectures, and add the packages that are compiled into the server.

Usage: ReleaseSbom.py <image> <version> <digest> <directory>...

Each directory is of one architecture. It has `sbom.json`, which Syft wrote in the CycloneDX format, and
`project.assets.json`, which NuGet wrote when the image was built. Prints one CycloneDX document. A scanner that looks
only at files cannot find those packages, because Native AOT links them into one executable.
"""

import json
import sys
from pathlib import Path


def compiled_packages(assets):
    """Return the (name, version) pairs of the NuGet packages with code that ends up in the executable."""
    packages = set()
    for framework in assets["project"]["frameworks"].values():
        # The runtime packs. Microsoft.*.Runtime.* has the libraries, and the ILCompiler package the native runtime.
        for dependency in framework.get("downloadDependencies", []):
            lower, upper = dependency["version"].strip("[]").split(",")
            if lower.strip() != upper.strip():
                raise ValueError(f"{dependency['name']} has no exact version: {dependency['version']}")
            packages.add((dependency["name"], lower.strip()))
    for target in assets["targets"].values():
        for key, library in target.items():
            files = [file for file in library.get("runtime", {}) if not file.endswith("/_._")]
            if library.get("type") == "package" and files:
                packages.add(tuple(key.split("/")))
    if not packages:
        raise ValueError("project.assets.json has no packages")
    return sorted(packages)


def join(image, version, digest, parts):
    """Join (sbom, assets) pairs. The first SBOM gives the format and the tools."""
    components = {}
    for sbom, assets in parts:
        for component in sbom.get("components", []):
            key = component.get("purl") or (component.get("type"), component["name"], component.get("version"))
            components.setdefault(key, component)
        for name, package_version in compiled_packages(assets):
            purl = f"pkg:nuget/{name}@{package_version}"
            components.setdefault(purl, {
                "type": "library", "bom-ref": purl, "name": name, "version": package_version, "purl": purl,
            })

    first = parts[0][0]
    # Without the dependencies, which name components that only one of the documents has.
    result = {key: value for key, value in first.items() if key not in ("components", "dependencies")}
    result["metadata"] = {**first.get("metadata", {}), "component": {
        "type": "container", "bom-ref": f"{image}@{digest}", "name": image, "version": version,
    }}
    result["components"] = list(components.values())
    return result


def main(arguments):
    if len(arguments) < 4:
        print(__doc__, file=sys.stderr)
        return 2
    image, version, digest, *directories = arguments
    parts = [tuple(json.loads((Path(directory) / name).read_text(encoding="utf-8"))
                   for name in ("sbom.json", "project.assets.json")) for directory in directories]
    json.dump(join(image, version, digest, parts), sys.stdout, indent=2)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
