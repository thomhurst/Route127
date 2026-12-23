import unittest

from ReleaseSbom import compiled_packages, join


def assets(architecture, version="[11.0.1, 11.0.1]"):
    return {
        "project": {"frameworks": {"net11.0": {"downloadDependencies": [
            {"name": f"Microsoft.NETCore.App.Runtime.NativeAOT.linux-{architecture}", "version": version}]}}},
        "targets": {"net11.0": {
            "Some.Library/2.0.0": {"type": "package", "runtime": {"lib/net11.0/Some.Library.dll": {}}},
            "Only.An.Analyzer/1.0.0": {"type": "package"},
            "Provided.By.Framework/1.0.0": {"type": "package", "runtime": {"lib/net11.0/_._": {}}},
            "Route127.Azure/0.1.0": {"type": "project", "runtime": {"bin/placeholder/Route127.Azure.dll": {}}},
        }},
    }


def sbom(*components):
    return {"bomFormat": "CycloneDX", "specVersion": "1.6", "metadata": {"tools": {}}, "dependencies": [{}],
            "components": list(components)}


OS = {"type": "operating-system", "name": "ubuntu", "version": "26.04"}


def library(architecture):
    return {"type": "library", "name": "libc6", "version": "1", "purl": f"pkg:deb/ubuntu/libc6@1?arch={architecture}"}


class ReleaseSbomTests(unittest.TestCase):
    def test_only_packages_with_code_in_the_executable(self):
        self.assertEqual(compiled_packages(assets("x64")), [
            ("Microsoft.NETCore.App.Runtime.NativeAOT.linux-x64", "11.0.1"), ("Some.Library", "2.0.0")])

    def test_a_version_range_is_rejected(self):
        with self.assertRaises(ValueError):
            compiled_packages(assets("x64", "[11.0.1, 12.0.0]"))

    def test_no_packages_is_an_error(self):
        with self.assertRaises(ValueError):
            compiled_packages({"project": {"frameworks": {}}, "targets": {}})

    def test_joins_both_architectures_without_duplicates(self):
        result = join("example/image", "1.2.3", "sha256:0", [
            (sbom(OS, library("amd64")), assets("x64")), (sbom(OS, library("arm64")), assets("arm64"))])
        self.assertEqual([component.get("purl", component["name"]) for component in result["components"]], [
            "ubuntu",
            "pkg:deb/ubuntu/libc6@1?arch=amd64",
            "pkg:nuget/Microsoft.NETCore.App.Runtime.NativeAOT.linux-x64@11.0.1",
            "pkg:nuget/Some.Library@2.0.0",
            "pkg:deb/ubuntu/libc6@1?arch=arm64",
            "pkg:nuget/Microsoft.NETCore.App.Runtime.NativeAOT.linux-arm64@11.0.1",
        ])
        self.assertEqual(result["metadata"]["component"]["version"], "1.2.3")
        self.assertNotIn("dependencies", result)


if __name__ == "__main__":
    unittest.main()
