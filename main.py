"""One-off Single Run for calculus (37314) in fall 2026.

Use only the course's own recordings. Process and send each two-week block
before starting the next one. The regular cross-course mailer is disabled.
"""

from datetime import date, timedelta
from pathlib import Path
import os
import time
import traceback

from src.runtime import config
from src.data.database import Database
from src.api.icourse import ICourseClient
from src.pipeline.lecture_runner import LectureRunner
from src.runtime.reporter import Reporter
from src.runtime.scheduler import Scheduler
from src.ai.summarizer import Summarizer
from src.ai.transcriber import Transcriber
from src.api.webvpn import SecondFactorError, WebVPNSession


def login_with_retry(max_attempts: int = 10) -> WebVPNSession:
    """Login to WebVPN + iCourse CAS, retrying on transient failures.

    The iCourse CAS step (authenticate_icourse) has its own inner retry
    loop for transient redirect-chain hiccups; this outer loop only runs
    when those inner retries are exhausted, which generally means the
    WebVPN session itself needs a fresh login.  5 attempts handles the
    long tail of times when CAS rejects multiple fresh sessions in a
    row before letting one through.
    """
    for attempt in range(max_attempts):
        try:
            vpn = WebVPNSession()
            print(f"\n[Login] WebVPN (attempt {attempt + 1}/{max_attempts})...")
            vpn.login()
            print("[Login] iCourse CAS...")
            vpn.authenticate_icourse()
            return vpn
        except SecondFactorError:
            vpn.session.close()
            raise
        except Exception as e:
            if attempt < max_attempts - 1:
                print(f"  Failed: {type(e).__name__}: {e}; retrying...")
                time.sleep(5)
            else:
                raise


def _check_session(client: ICourseClient) -> None:
    """Verify WebVPN session; re-login in place if expired.

    Mutates ``client`` so background workers holding the same instance
    automatically pick up refreshed cookies.
    """
    if client.check_alive():
        return
    print("[Session] WebVPN session expired, re-logging in...")
    client.vpn = login_with_retry()
    client._userinfo = None


def _enumerate_lectures(client: ICourseClient, db: Database,
                        reporter: Reporter) -> list[tuple[str, str, dict]]:
    """Sync, fast: list every (course_id, course_title, lecture) we'll
    process this run.  Done up-front so the prefetch loop can see across
    course boundaries when picking the "next" lecture."""
    out: list[tuple[str, str, dict]] = []
    for course_id in config.COURSE_IDS:
        try:
            _check_session(client)
            detail = client.get_course_detail(course_id)
            course_title = detail["title"]
            teacher = detail["teacher"]
            lectures = detail["lectures"]
            playback_count = sum(1 for l in lectures if l.get("has_playback"))
            reporter.course_header(
                course_id, course_title, teacher,
                total=len(lectures), playback=playback_count,
            )
            db.upsert_course(course_id, course_title, teacher)

            # School system sometimes lists duplicate lectures; dedup the
            # raw list so the same logic produces the same outcome each run.
            # When a sub_title appears more than once, keep the first one
            # that has playback; if none have playback, keep the first.
            seen_sub_titles: dict[str, dict] = {}
            deduped = []
            for lec in lectures:
                title = lec.get("sub_title", "")
                if not title:
                    deduped.append(lec)
                    continue
                existing = seen_sub_titles.get(title)
                if existing is None:
                    seen_sub_titles[title] = lec
                    deduped.append(lec)
                elif not existing.get("has_playback") and lec.get("has_playback"):
                    # replace the earlier no-playback entry in place so the
                    # processing order stays chronological
                    deduped[deduped.index(existing)] = lec
                    seen_sub_titles[title] = lec
                    reporter.course_dedup_skip(title, existing["sub_id"])
                else:
                    reporter.course_dedup_skip(title, lec["sub_id"])
            lectures = deduped

            known_processed = db.get_processed_sub_ids(course_id)
            new_lectures = [
                lec for lec in lectures
                if lec.get("has_playback")
                and str(lec["sub_id"]) not in known_processed
            ]
            unprocessed = db.get_unprocessed_lectures(course_id)
            new_ids = {str(lec["sub_id"]) for lec in new_lectures}
            retry_only = [
                {"sub_id": u["sub_id"], "sub_title": u["sub_title"],
                 "date": u["date"]}
                for u in unprocessed if u["sub_id"] not in new_ids
            ]
            new_lectures.extend(retry_only)
            reporter.course_new_count(len(new_lectures))
            if not new_lectures:
                continue

            for lecture in new_lectures:
                sub_id = str(lecture["sub_id"])
                db.insert_lecture(
                    sub_id, course_id,
                    lecture.get("sub_title", ""),
                    lecture.get("date", ""),
                )
                out.append((course_id, course_title, lecture))
        except Exception:
            reporter.course_enumeration_error(course_id)
            raise
    return out


def _drive_lectures(client: ICourseClient, db: Database,
                    scheduler: Scheduler, transcriber: Transcriber,
                    summarizer: Summarizer, reporter: Reporter,
                    all_lectures: list[tuple[str, str, dict]],
                    deadline: float) -> None:
    """Phase 2: run each lecture through LectureRunner.

    Pre-schedules the first lecture's prefetch (audio + images) before
    entering the loop; subsequent prefetches are kicked off from inside
    each LectureRunner.run via ``next_info``.
    """
    if not all_lectures:
        return

    runner = LectureRunner(
        client, db, scheduler, transcriber, summarizer, reporter,
    )

    first_course, _, first_lec = all_lectures[0]
    runner.prefetch_first(first_course, str(first_lec["sub_id"]))

    for i, (course_id, course_title, lecture) in enumerate(all_lectures):
        if time.monotonic() >= deadline:
            raise TimeoutError("Stopping early to persist progress. Resume on this branch.")
        sub_id = str(lecture["sub_id"])
        next_info: tuple[str, str] | None = None
        if i + 1 < len(all_lectures):
            next_course, _, next_lec = all_lectures[i + 1]
            next_info = (next_course, str(next_lec["sub_id"]))

        _check_session(client)
        try:
            runner.run(course_id, course_title, lecture, next_info=next_info)
        except Exception:
            reporter.lecture_error(sub_id)
            traceback.print_exc()
        finally:
            # Belt-and-braces: drop any lingering prefetch entry for this
            # lecture so we don't leak bytes if the runner crashed before
            # PPTPipeline.submit released the cache.
            scheduler.image_cache.discard(sub_id)
            scheduler.audio_downloader.release(sub_id)


CALCULUS_ID = "37314"
TERM_START = date(2026, 9, 7)


def _fortnight(iso_date: str) -> int:
    day = date.fromisoformat(iso_date)
    index = (day - TERM_START).days // 14
    if not 0 <= index < 8:
        raise ValueError(f"Lecture outside fall 2026 teaching weeks: {day}")
    return index


def _mail_fortnight(db: Database, index: int) -> bool:
    from scripts.export_course import _build_plain, _send_md_email

    start = TERM_START + timedelta(weeks=2 * index)
    stop = start + timedelta(days=14)
    rows = [dict(r) for r in db.conn.execute(
        """SELECT l.sub_id, l.sub_title, l.date, l.summary, l.processed_at,
                  l.emailed_at, c.title, c.teacher
           FROM lectures l JOIN courses c ON l.course_id = c.course_id
           WHERE l.course_id = ? AND l.date >= ? AND l.date < ?
           ORDER BY l.date, CAST(l.sub_id AS INTEGER)""",
        (CALCULUS_ID, start.isoformat(), stop.isoformat()),
    )]
    pending = [r for r in rows if not r["emailed_at"]]
    label = f"第{index*2+1:02d}–{index*2+2:02d}周"
    if not pending:
        print(f"[37314] {label}: already sent or no available recordings")
        return True
    missing = [r["sub_id"] for r in pending if not r["processed_at"]
               or not (r["summary"] or "").strip()]
    if missing:
        print(f"::warning::[37314] {label}: missing summaries for {missing}")
        # Do not email a partial batch while failed recordings still need
        # processing. An empty, already processed transcript is different:
        # disclose the omission rather than blocking a whole fortnight.
        if any(not r["processed_at"] for r in pending):
            return False
        pending = [r for r in pending if r["sub_id"] not in missing]
        if not pending:
            return False

    title = pending[0]["title"]
    dates = f"{start:%m.%d}–{stop - timedelta(days=1):%m.%d}"
    heading = f"{title} · {label}（{dates}）"
    data = _build_plain(heading, pending[0]["teacher"], pending).encode("utf-8")
    if missing:
        data += ("\n\n未生成摘要的录播 ID：" + "、".join(map(str, missing)) + "\n").encode("utf-8")
    filename = f"微积分_37314_{label}.md"
    _send_md_email(f"[iCourse] 微积分 37314 · {label}（{dates}）", [(data, filename)])
    db.mark_emailed_batch([str(r["sub_id"]) for r in pending])
    print(f"[37314] {label}: SMTP accepted {len(pending)} summaries, {len(data)} bytes")
    return not missing


def run():
    """One-off catch-up of course 37314 only, via Single Run."""
    if os.environ.get("GITHUB_ACTIONS") == "true" and (
        os.environ.get("GITHUB_EVENT_NAME") != "workflow_dispatch"
        or os.environ.get("GITHUB_WORKFLOW") != "Single Run"
    ):
        raise RuntimeError("Use the manual Single Run workflow on this branch")
    if config.COURSE_IDS != [CALCULUS_ID]:
        raise ValueError("This branch only accepts course 37314")
    if not all([config.SMTP_EMAIL, config.SMTP_PASSWORD, config.RECEIVER_EMAIL]):
        raise RuntimeError("Missing email configuration")
    if not Path(config.DB_PATH).is_file():
        raise RuntimeError("Existing database unavailable. Refusing to start from scratch.")
    # The workflow step has 350 minutes. Leave time for the final lecture
    # and for the workflow's database deployment even on a very long course.
    deadline = time.monotonic() + 315 * 60
    reporter = Reporter()
    reporter.run_header()
    db = Database()
    client = ICourseClient(login_with_retry())
    lectures = _enumerate_lectures(client, db, reporter)
    count = db.conn.execute(
        "SELECT COUNT(*) FROM lectures WHERE course_id = ?", (CALCULUS_ID,)
    ).fetchone()[0]
    if not count:
        raise RuntimeError("No 37314 recordings in database. Nothing sent.")

    groups = [[] for _ in range(8)]
    for item in lectures:
        groups[_fortnight(item[2]["date"])].append(item)
    for row in db.conn.execute(
        "SELECT DISTINCT date FROM lectures WHERE course_id = ? AND emailed_at IS NULL",
        (CALCULUS_ID,),
    ):
        _fortnight(row[0])

    transcriber = Transcriber()
    summarizer = Summarizer()
    scheduler = Scheduler(reporter=reporter)
    incomplete = []
    try:
        for i, group in enumerate(groups):
            group.sort(key=lambda item: (item[2]["date"], int(item[2]["sub_id"])))
            _drive_lectures(client, db, scheduler, transcriber, summarizer,
                            reporter, group, deadline)
            if not _mail_fortnight(db, i):
                incomplete.append(i + 1)
    finally:
        scheduler.shutdown()
    reporter.run_footer()
    if incomplete:
        raise RuntimeError(f"Incomplete fortnights (1-based): {incomplete}")


if __name__ == "__main__":
    run()
