import sqlite3
import tempfile
import unittest
from pathlib import Path

from scripts.delete_course import delete_selected
from src.data.schema import SCHEMA_SQL


class DeleteCourseTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "courses.db"
        self.db = sqlite3.connect(self.path)
        self.addCleanup(self.db.close)
        self.db.executescript(SCHEMA_SQL)
        with self.db:
            self.db.executemany("INSERT INTO courses(course_id) VALUES (?)", [("1",), ("2",)])
            self.db.executemany("INSERT INTO lectures(sub_id, course_id) VALUES (?, ?)",
                                [("10", "1"), ("11", "1"), ("20", "2")])
            self.db.execute("INSERT INTO ppt_pages(sub_id, page_num, created_sec) "
                            "SELECT sub_id, 1, 0 FROM lectures")

    def ids(self, query):
        return {row[0] for row in self.db.execute(query)}

    def test_invalid_selection_preserves_entire_batch(self):
        for courses, lectures in [("1", "10,20"), ("1", "10,99"), ("1,99", ""),
                                  ("1", " "), ("1,", ""), ("1", "10x")]:
            with self.subTest(courses=courses, lectures=lectures), self.assertRaises(ValueError):
                delete_selected(self.path, courses, lectures)
            self.assertEqual(self.ids("SELECT sub_id FROM ppt_pages"), {"10", "11", "20"})
            self.assertEqual(self.ids("SELECT sub_id FROM lectures"), {"10", "11", "20"})
            self.assertEqual(self.ids("SELECT course_id FROM courses"), {"1", "2"})

    def test_multi_course_selection_and_entire_course(self):
        delete_selected(self.path, "1, 2", "10, 20,10")
        self.assertEqual(self.ids("SELECT sub_id FROM lectures"), {"11"})
        self.assertEqual(self.ids("SELECT sub_id FROM ppt_pages"), {"11"})
        self.assertEqual(self.ids("SELECT course_id FROM courses"), {"1"})
        delete_selected(self.path, "1", "")
        self.assertFalse(self.ids("SELECT sub_id FROM lectures"))
        self.assertFalse(self.ids("SELECT sub_id FROM ppt_pages"))
        self.assertFalse(self.ids("SELECT course_id FROM courses"))
