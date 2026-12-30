# Copyright © 2026 Pathway

import os
from io import BytesIO

import pytest


def test_docling_equation_heading_stays_with_its_body(monkeypatch, tmp_path):
    for name in ("LD_LIBRARY_PATH", "QT_QPA_FONTDIR", "QT_QPA_PLATFORM_PLUGIN_PATH"):
        monkeypatch.setenv(name, os.environ.get(name, ""))
    monkeypatch.setenv("TORCHINDUCTOR_CACHE_DIR", str(tmp_path / "torchinductor"))
    pytest.importorskip("docling")
    docx = pytest.importorskip("docx")

    from docling_core.types.io import DocumentStream
    from docx.oxml import parse_xml
    from docx.oxml.ns import nsdecls

    from pathway.xpacks.llm._docling_chunking import _HierarchicalChunker
    from pathway.xpacks.llm.parsers import DoclingParser

    source = docx.Document()
    heading = source.add_heading("Before ", 1)
    heading._p.append(
        parse_xml(f"<m:oMath {nsdecls('m')}><m:r><m:t>y=2</m:t></m:r></m:oMath>")
    )
    heading.add_run(" after")
    source.add_paragraph("Body under it.")
    contents = BytesIO()
    source.save(contents)
    contents.seek(0)

    parser = DoclingParser(chunk=False)
    document = parser.converter.convert(
        DocumentStream(name="document.pdf", stream=contents)
    ).document
    text, _ = parser.format_document(document)
    assert text.count("Before $y=2$ after") == 1
    assert "Body under it." in text

    chunks = list(_HierarchicalChunker().chunk(document))
    assert [chunk.text for chunk in chunks] == ["Body under it."]
    assert chunks[0].meta.headings == ["Before $y=2$ after"]
