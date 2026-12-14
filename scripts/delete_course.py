"""Delete selected courses or lectures from the local study database."""

import os
import re
import sqlite3
import sys
from contextlib import closing
from pathlib import Path


def parse_ids(value: str) -> list[str]:
    ids = [item.strip() for item in value.split(",")]
    if not all(re.fullmatch(r"[0-9]+", item) for item in ids):
        raise ValueError("Expected a comma-separated list of numeric IDs")
    return list(dict.fromkeys(ids))


def delete_selected(db_path: Path, course_ids: str, sub_ids: str) -> None:
    courses = parse_ids(course_ids)
    lectures = parse_ids(sub_ids) if sub_ids != "" else []
    uri = db_path.resolve().as_uri() + "?mode=rw"
    with closing(sqlite3.connect(uri, uri=True)) as db, db:
        db.execute("PRAGMA foreign_keys = ON")
        db.execute("BEGIN IMMEDIATE")
        for course in courses:
            if not db.execute("SELECT 1 FROM courses WHERE course_id = ?", (course,)).fetchone():
                raise ValueError("A selected course does not exist")

        for lecture in lectures:
            owner = db.execute("SELECT course_id FROM lectures WHERE sub_id = ?", (lecture,)).fetchone()
            if owner is None or owner[0] not in courses:
                raise ValueError("A selected lecture does not belong to the selected courses")

        if lectures:
            db.executemany("DELETE FROM ppt_pages WHERE sub_id = ?", ((sid,) for sid in lectures))
            db.executemany("DELETE FROM lectures WHERE sub_id = ?", ((sid,) for sid in lectures))
        else:
            for course in courses:
                db.execute("DELETE FROM ppt_pages WHERE sub_id IN "
                           "(SELECT sub_id FROM lectures WHERE course_id = ?)", (course,))
                db.execute("DELETE FROM lectures WHERE course_id = ?", (course,))

        db.executemany(
            "DELETE FROM courses WHERE course_id = ? AND NOT EXISTS "
            "(SELECT 1 FROM lectures WHERE lectures.course_id = courses.course_id)",
            ((course,) for course in courses),
        )


if __name__ == "__main__":
    try:
        delete_selected(Path("data/icourse.db"), os.environ["COURSE_IDS"], os.environ["SUB_IDS"])
    except (ValueError, sqlite3.Error) as error:
        sys.exit(str(error))
