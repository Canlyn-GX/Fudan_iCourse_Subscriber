import unittest
from unittest.mock import patch

from scripts.export_course import _clean_pdf_fragment, _course_pdf

try:
    import nh3
    from weasyprint.urls import URLFetcher
except ImportError:
    URLFetcher = None


@unittest.skipUnless(URLFetcher, "PDF export dependencies are optional")
class PDFExportTests(unittest.TestCase):
    def test_only_registered_image_is_kept(self):
        html = _clean_pdf_fragment(
            '<img src="cid:one"><img src="cid:other">'
            '<img alt="Course diagram" src="https://example.invalid/diagram.png">'
            '<p style="color:red">Review notes</p>',
            {"one": b"generated"},
        )
        self.assertIn('src="cid:one"', html)
        self.assertIn('alt="Course diagram"', html)
        self.assertIn("Review notes", html)
        self.assertNotIn("cid:other", html)
        self.assertNotIn("example.invalid", html)
        self.assertNotIn("style=", html)

    def test_pdf_uses_internal_resources(self):
        summary = "Equation: $x_i$.\n\n![Course diagram](https://example.invalid/diagram.png)"
        lectures = [{"sub_title": "Review", "date": "2026-12-14", "summary": summary}]
        with patch.object(URLFetcher, "fetch") as default_fetch:
            result = _course_pdf("Algebra", "Instructor", lectures)
            default_fetch.assert_not_called()
        self.assertTrue(result.startswith(b"%PDF-"))
        self.assertIn(b"/Subtype /Image", result)
