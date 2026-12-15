"""
notifier.py - email a summary after every run (success or failure).

Primary path: Snowflake sends the email. After each run this calls the stored
procedure SP_SEND_RUN_EMAIL (sql/setup/05_email_notification.sql), which emails
everyone listed in the NOTIFY_RECIPIENTS table. No SMTP settings are needed.

Fallback: only if the Snowflake email cannot be sent (for example Snowflake itself
is unreachable), the email goes out over SMTP when the settings below exist.
If they do not exist, the fallback is skipped. So nobody gets two emails.

SMTP settings (optional; Azure: Function App > Settings > Environment variables):

  NOTIFY_EMAILS    people to email, separated by commas or semicolons
  SMTP_SERVER      e.g. smtp.office365.com or smtp.gmail.com
  SMTP_PORT        587 (STARTTLS, default) or 465 (SSL)
  SMTP_USERNAME    the sending mailbox login
  SMTP_PASSWORD    its password / app password
  MAIL_FROM        sender address (defaults to SMTP_USERNAME)

If NOTIFY_EMAILS or SMTP_SERVER is missing, nothing is sent. Sending an email can
never make the pipeline fail: any mail error is only written to the log.
"""

import logging
import os
import re
import smtplib
import traceback
from datetime import datetime, timezone
from email.message import EmailMessage
from html import escape


def recipients() -> list:
    raw = os.environ.get("NOTIFY_EMAILS", "")
    return [a.strip() for a in re.split(r"[;,\s]+", raw) if a.strip()]


def build_message(results: list, silver_lines: list, error) -> tuple:
    """Return (subject, body)."""
    results = results or []
    rejected = sum(int(r.get("rows_rejected") or 0) for r in results)
    loaded = sum(int(r.get("rows_loaded") or 0) for r in results)
    failed_files = [r for r in results if r.get("status") == "FAILED"]

    if error or failed_files:
        status = "FAILED"
    elif rejected:
        status = "SUCCESS (some rows rejected)"
    else:
        status = "SUCCESS"

    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    lines = [
        f"Mystery Shopper pipeline: {status}",
        f"Finished: {now}",
        "",
        f"Bronze: {len(results)} file(s) processed, {loaded} rows loaded, {rejected} rows rejected",
    ]
    if results:
        lines.append("")
        for r in results:
            lines.append(
                f"  {r['file']}\n"
                f"    {r['table']}: {r['status']}  read={r['rows_read']} "
                f"loaded={r['rows_loaded']} rejected={r['rows_rejected']}"
            )
    elif not error:
        lines.append("  No new files on SFTP this time.")

    if silver_lines:
        lines += ["", "Silver:"] + [f"  {s}" for s in silver_lines]

    if error:
        text = "".join(traceback.format_exception(type(error), error, error.__traceback__))
        lines += ["", f"Error: {type(error).__name__}: {error}", "", text[-3000:]]
    if rejected:
        lines += ["", "Rejected rows are in the *_REJECTS tables (reason in DQ_REASON); see FILE_AUDIT."]

    day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    return f"[{status}] Mystery Shopper pipeline - {day}", "\n".join(lines)


# ------------------------------------------------------------ HTML email ----
GREEN, AMBER, RED, GREY = "#1e7e34", "#b26a00", "#b3261e", "#5f6368"
BANNER = {  # status -> (text colour, background)
    "SUCCESS": (GREEN, "#e6f4ea"),
    "WARN": (AMBER, "#fff4e0"),
    "FAILED": (RED, "#fdecea"),
}
FILE_STATUS_COLOR = {
    "LOADED": GREEN,
    "LOADED_WITH_REJECTS": AMBER,
    "LOADED_WITH_WARNINGS": AMBER,
    "REJECTED": RED,
    "FAILED": RED,
    "SEEDED": GREY,
}
SILVER_LINE = re.compile(r"^(\w+): (FULL|INCREMENTAL) load, (\d+) bronze rows, (\d+) silver rows$")
TH = "padding:8px 10px;background:#f1f3f4;border-bottom:2px solid #d0d4d9;font-size:12px;color:#444;text-align:{a};"
TD = "padding:8px 10px;border-bottom:1px solid #e3e6ea;font-size:13px;color:#202124;text-align:{a};"


def _nice_table(name: str) -> str:
    """MYSTERY_SHOPPING_CATEGORIES -> Categories"""
    return str(name).replace("MYSTERY_SHOPPING_", "").replace("_", " ").title()


def _table(headers: list, rows: list, aligns: list) -> str:
    """rows hold ready-made HTML (already escaped)."""
    head = "".join(f'<th style="{TH.format(a=a)}">{h}</th>' for h, a in zip(headers, aligns))
    body = "".join(
        "<tr>" + "".join(f'<td style="{TD.format(a=a)}">{c}</td>' for c, a in zip(row, aligns)) + "</tr>"
        for row in rows
    )
    return (f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
            f'style="border-collapse:collapse;border:1px solid #e3e6ea;">'
            f"<tr>{head}</tr>{body}</table>")


def _section(title: str, inner: str) -> str:
    return (f'<h3 style="margin:26px 0 8px;font-size:15px;color:#202124;">{escape(title)}</h3>{inner}')


def _stat(label: str, value, color: str = "#202124") -> str:
    return (f'<td align="center" style="padding:14px 6px;border:1px solid #e3e6ea;background:#fafbfc;">'
            f'<div style="font-size:24px;font-weight:bold;color:{color};">{value}</div>'
            f'<div style="font-size:12px;color:{GREY};margin-top:2px;">{escape(label)}</div></td>')


def build_html(results: list, silver_lines: list, error) -> tuple:
    """Return (subject, html) - the same facts as build_message, laid out as tables."""
    subject, _ = build_message(results, silver_lines, error)
    results = sorted(results or [], key=lambda r: (str(r.get("table")), str(r.get("file"))))
    rejected = sum(int(r.get("rows_rejected") or 0) for r in results)
    loaded = sum(int(r.get("rows_loaded") or 0) for r in results)
    n_failed = sum(1 for r in results if r.get("status") == "FAILED")
    if error or n_failed:
        kind, label = "FAILED", "FAILED"
    elif rejected:
        kind, label = "WARN", "SUCCESS - some rows were rejected"
    else:
        kind, label = "SUCCESS", "SUCCESS"
    fg, bg = BANNER[kind]
    now = datetime.now(timezone.utc).strftime("%d %b %Y, %H:%M UTC")

    parts = [
        f'<div style="background:{bg};border-left:6px solid {fg};padding:16px 20px;">'
        f'<div style="font-size:12px;letter-spacing:1px;color:{GREY};">METRO EXPRESS</div>'
        f'<div style="font-size:22px;font-weight:bold;color:#202124;margin:2px 0;">Mystery Shopper Pipeline</div>'
        f'<div style="font-size:16px;font-weight:bold;color:{fg};">{escape(label)}</div>'
        f'<div style="font-size:12px;color:{GREY};margin-top:4px;">Finished {escape(now)}</div></div>',

        '<table role="presentation" width="100%" cellpadding="0" cellspacing="8" '
        'style="border-collapse:separate;margin-top:14px;"><tr>'
        + _stat("Files processed", len(results))
        + _stat("Rows loaded", f"{loaded:,}", GREEN)
        + _stat("Rows rejected", f"{rejected:,}", AMBER if rejected else "#202124")
        + _stat("Files failed", n_failed, RED if n_failed else "#202124")
        + "</tr></table>",
    ]

    if results:
        rows = []
        for r in results:
            color = FILE_STATUS_COLOR.get(r.get("status"), GREY)
            rows.append([
                f"<b>{escape(_nice_table(r['table']))}</b>"
                f'<div style="font-size:11px;color:{GREY};word-break:break-all;">{escape(str(r["file"]))}</div>',
                f'<span style="color:{color};font-weight:bold;">{escape(str(r["status"]).replace("_", " ").title())}</span>',
                f"{int(r.get('rows_read') or 0):,}",
                f"{int(r.get('rows_loaded') or 0):,}",
                f'<span style="color:{AMBER if int(r.get("rows_rejected") or 0) else "#202124"};">'
                f"{int(r.get('rows_rejected') or 0):,}</span>",
            ])
        parts.append(_section("Bronze load - per file", _table(
            ["File", "Status", "Read", "Loaded", "Rejected"], rows,
            ["left", "left", "right", "right", "right"])))

        problems = [r for r in results if int(r.get("rows_rejected") or 0) or r.get("status") == "FAILED"]
        if problems:
            rows = [[escape(_nice_table(r["table"])),
                     f'<span style="word-break:break-all;">{escape(str(r["file"]))}</span>',
                     escape(str(r.get("message") or "-"))] for r in problems]
            parts.append(_section("Rejected rows and failures - why", _table(
                ["Table", "File", "Reason"], rows, ["left", "left", "left"])))
    elif not error:
        parts.append(_section("Bronze load", '<p style="font-size:13px;">No new files on SFTP this time.</p>'))

    if silver_lines:
        rows, notes = [], []
        for line in silver_lines:
            m = SILVER_LINE.match(str(line))
            if m:
                rows.append([escape(_nice_table(m.group(1))), m.group(2).title(),
                             f"{int(m.group(3)):,}", f"{int(m.group(4)):,}"])
            else:
                notes.append(f'<p style="font-size:13px;color:{AMBER};">{escape(str(line))}</p>')
        inner = (_table(["Table", "Load", "Bronze rows", "Silver rows"], rows,
                        ["left", "left", "right", "right"]) if rows else "") + "".join(notes)
        parts.append(_section("Silver build", inner))

    if error:
        text = "".join(traceback.format_exception(type(error), error, error.__traceback__))[-2000:]
        parts.append(_section("Error", (
            f'<p style="font-size:13px;color:{RED};"><b>{escape(type(error).__name__)}</b>: {escape(str(error))}</p>'
            f'<pre style="background:#f6f8fa;padding:10px;font-size:11px;white-space:pre-wrap;'
            f'border:1px solid #e3e6ea;">{escape(text)}</pre>')))

    if rejected:
        parts.append(f'<p style="font-size:12px;color:{GREY};margin-top:20px;">Rejected rows are saved in the '
                     "*_REJECTS tables (reason in DQ_REASON). Every file attempt is recorded in FILE_AUDIT.</p>")
    parts.append(f'<p style="font-size:11px;color:{GREY};margin-top:24px;border-top:1px solid #e3e6ea;'
                 'padding-top:10px;">Automated message from the Mystery Shopper pipeline.</p>')

    html = ('<html><body style="margin:0;padding:16px;background:#ffffff;'
            'font-family:Segoe UI,Arial,sans-serif;color:#202124;">'
            '<div style="max-width:760px;margin:0 auto;">' + "".join(parts) + "</div></body></html>")
    return subject, html


def send_email(subject: str, body: str) -> None:
    to = recipients()
    server = os.environ.get("SMTP_SERVER")
    if not to or not server:
        logging.info("Email notification skipped (NOTIFY_EMAILS or SMTP_SERVER not set)")
        return
    port = int(os.environ.get("SMTP_PORT", "587"))
    user = os.environ.get("SMTP_USERNAME")
    password = os.environ.get("SMTP_PASSWORD")

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = os.environ.get("MAIL_FROM") or user
    msg["To"] = ", ".join(to)
    msg.set_content(body)

    if port == 465:
        smtp = smtplib.SMTP_SSL(server, port, timeout=30)
    else:
        smtp = smtplib.SMTP(server, port, timeout=30)
    with smtp:
        if port != 465:
            smtp.starttls()
        if user and password:
            smtp.login(user, password)
        smtp.send_message(msg)
    logging.info("Notification email sent to %d recipient(s)", len(to))


def send_via_snowflake(subject: str, body: str, html: bool = False) -> None:
    """Send the email from Snowflake (SYSTEM$SEND_EMAIL through a stored procedure).
    html=True uses SP_SEND_RUN_EMAIL_HTML (formatted); otherwise SP_SEND_RUN_EMAIL (plain text)."""
    from connection import get_snowflake  # imported here so a connection problem cannot break import

    conn = get_snowflake()
    try:
        cur = conn.cursor()
        proc = "SP_SEND_RUN_EMAIL_HTML" if html else "SP_SEND_RUN_EMAIL"
        cur.execute(f"CALL {proc}(%s, %s)", (subject, body))
        logging.info("Snowflake email (%s): %s", "html" if html else "plain", cur.fetchone()[0])
    finally:
        conn.close()


def notify_run(results: list, silver_lines: list, error=None) -> None:
    """Build and send the summary. Never raises."""
    try:
        subject, body = build_message(results, silver_lines, error)
        try:  # 1. formatted (HTML) email from Snowflake
            _, html = build_html(results, silver_lines, error)
            if len(html.encode("utf-8")) > 30000:  # Snowflake limits the body size
                raise ValueError("HTML email too large, using plain text")
            send_via_snowflake(subject, html, html=True)
            return
        except Exception:
            logging.exception("HTML email failed - trying the plain-text Snowflake email")
        try:  # 2. plain-text email from Snowflake
            send_via_snowflake(subject, body[:8000])
            return
        except Exception:
            logging.exception("Snowflake email failed - trying SMTP as a fallback")
        send_email(subject, body)  # 3. SMTP, only if its settings exist
    except Exception:
        logging.exception("Could not send notification email (pipeline result is not affected)")
