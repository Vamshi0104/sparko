"""Build a local, deterministic VSIX from explicit inputs only."""

import json
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo


def build() -> Path:
    ui = Path("editors/vscode")
    package = json.loads((ui / "package.json").read_bytes())
    stage = Path("target/vscode18/extension")
    files = {
        name: ui / name
        for name in (
            "package.json",
            "client.js",
            "extension.js",
            "panel.js",
            "README.md",
            "CHANGELOG.md",
            "icon.png",
        )
    }
    files["LICENSE.txt"] = Path("LICENSE")
    files["server/server.py"] = Path("editors/server/server.py")
    for name in [
        "analyzer",
        "reporting",
        "rules",
        "diagnostic",
        "eventlog",
        "wire",
        "domain",
        "economics",
    ]:
        files[f"server/sparko/{name}.py"] = Path(f"src/sparko/{name}.py")
    output = Path("dist") / f"{package['name']}-{package['version']}.vsix"
    output.parent.mkdir(exist_ok=True)
    manifest = f"""<?xml version="1.0" encoding="utf-8"?>
<PackageManifest Version="2.0.0" xmlns="http://schemas.microsoft.com/developer/vsx-schema/2011" xmlns:d="http://schemas.microsoft.com/developer/vsx-schema-design/2011">
<Metadata>
<Identity Language="en-US" Id="{package["name"]}" Version="{package["version"]}" Publisher="{package["publisher"]}" />
<DisplayName>{package["displayName"]}</DisplayName>
<Description xml:space="preserve">{package["description"]}</Description>
<Tags>pyspark,spark,diagnostics,performance,python</Tags>
<Categories>Linters</Categories>
<GalleryFlags>Public</GalleryFlags>
<License>extension/LICENSE.txt</License>
<Icon>extension/icon.png</Icon>
<Properties>
<Property Id="Microsoft.VisualStudio.Code.Engine" Value="{package["engines"]["vscode"]}" />
<Property Id="Microsoft.VisualStudio.Code.ExtensionKind" Value="ui" />
<Property Id="Microsoft.VisualStudio.Code.ExecutesCode" Value="true" />
<Property Id="Microsoft.VisualStudio.Services.Links.Source" Value="{package["repository"]["url"]}" />
<Property Id="Microsoft.VisualStudio.Services.Links.Support" Value="{package["repository"]["url"]}/issues" />
<Property Id="Microsoft.VisualStudio.Services.Links.Learn" Value="{package["homepage"]}" />
<Property Id="Microsoft.VisualStudio.Services.GitHubFlavoredMarkdown" Value="true" />
<Property Id="Microsoft.VisualStudio.Services.Content.Pricing" Value="Free" />
</Properties>
</Metadata>
<Installation><InstallationTarget Id="Microsoft.VisualStudio.Code"/></Installation><Dependencies/>
<Assets>
<Asset Type="Microsoft.VisualStudio.Code.Manifest" Path="extension/package.json" Addressable="true"/>
<Asset Type="Microsoft.VisualStudio.Services.Content.Details" Path="extension/README.md" Addressable="true"/>
<Asset Type="Microsoft.VisualStudio.Services.Content.Changelog" Path="extension/CHANGELOG.md" Addressable="true"/>
<Asset Type="Microsoft.VisualStudio.Services.Content.License" Path="extension/LICENSE.txt" Addressable="true"/>
<Asset Type="Microsoft.VisualStudio.Services.Icons.Default" Path="extension/icon.png" Addressable="true"/>
</Assets></PackageManifest>"""
    types = (
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
    )
    for ext, mime in (
        ("vsixmanifest", "text/xml"),
        ("js", "application/javascript"),
        ("json", "application/json"),
        ("py", "text/plain"),
        ("md", "text/markdown"),
        ("png", "image/png"),
    ):
        types += f'<Default Extension="{ext}" ContentType="{mime}"/>'
    entries = {
        "[Content_Types].xml": (types + "</Types>").encode(),
        "extension.vsixmanifest": manifest.encode(),
    }
    for name, source in files.items():
        data = source.read_bytes()
        if any(
            s in data
            for s in (b".private/", b"/Users/", b"NEVER_EXECUTE", b"PRIVATE KEY")
        ):
            raise ValueError(name)
        dest = stage / name
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)
        entries["extension/" + name] = data
    with ZipFile(output, "w") as archive:
        for name, data in entries.items():
            archive.writestr(ZipInfo(name), data, compress_type=ZIP_DEFLATED)
    return output


if __name__ == "__main__":
    print(build())
