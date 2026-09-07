"""Thin Google Drive wrapper for the daily append job.

Wraps just the operations drive_sync needs, so the rest of the codebase
never touches the raw Drive API:

    find_file(folder_id, name)      -> file id or None
    download_file(file_id, path)    -> download to a local path
    replace_file(file_id, path)     -> overwrite an existing file's bytes
    upload_file(folder_id, name, path) -> create a new file in a folder
    upsert_file(folder_id, name, path) -> replace if present, else create

Auth prefers OAuth *user* credentials (you log in once in a browser; a
refresh token is then cached and reused unattended). This is required on a
personal Gmail Drive because a service account has no storage quota there
and therefore cannot CREATE files (only edit existing ones) — which breaks
creating the futures per-year file, the .dates.json sidecars, and archive
copies. With OAuth, new files are owned by you, so create and replace both
work. A service-account key is still accepted as a fallback (e.g. for
Shared Drives). See drive_config.py for setup.
"""

from __future__ import annotations

import io
import json
import logging
import os
from pathlib import Path

from google.oauth2 import service_account
from google.oauth2.credentials import Credentials as UserCredentials
from google.auth.transport.requests import Request as GoogleAuthRequest
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from googleapiclient.http import MediaFileUpload, MediaIoBaseDownload

import drive_config

logger = logging.getLogger(__name__)


class DriveError(RuntimeError):
    """Any failure talking to Google Drive."""


# Explicit content types for the file kinds this pipeline uploads.
# MediaFileUpload cannot guess a mimetype for .parquet, and a resumable
# upload with an unknown type falls back to application/octet-stream; set
# it explicitly so Drive metadata is correct and the session is reliable.
_MIMETYPES = {
    ".parquet": "application/octet-stream",
    ".csv": "text/csv",
    ".json": "application/json",
}


def _guess_mimetype(path: Path) -> str:
    """Best-effort content type for a file we upload to Drive."""
    return _MIMETYPES.get(path.suffix.lower(), "application/octet-stream")


def _read_json_source(value, description):
    """Parse a JSON value that is either inline JSON or a path to a file.

    Returns the parsed dict, or None if value is falsy. Raises DriveError
    on a bad path or unparseable JSON.
    """
    if not value:
        return None
    value = value.strip()
    if value.startswith("{"):
        try:
            return json.loads(value)
        except json.JSONDecodeError as error:
            raise DriveError(f"{description} is not valid JSON: {error}") from error
    path = Path(value)
    if not path.exists():
        raise DriveError(
            f"{description} looks like a path but the file does not exist: {path}"
        )
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        raise DriveError(f"{description} is not valid JSON: {error}") from error


def _load_oauth_credentials():
    """Build OAuth *user* credentials, or return None if not configured.

    Precedence:
      1. cached token  (DRIVE_OAUTH_TOKEN_ENV inline JSON, or DRIVE_OAUTH_TOKEN file)
      2. client-secret flow (opens a browser once, then caches the token)

    A cached token is refreshed silently when expired. The refreshed token
    is written back to the DRIVE_OAUTH_TOKEN file so later runs stay
    unattended. Returns None when neither a token nor a client secret is
    available, so the caller can fall back to a service account.
    """
    scopes = drive_config.DRIVE_SCOPES
    token_env = os.getenv(getattr(drive_config, "DRIVE_OAUTH_TOKEN_ENV", ""))
    token_path = Path(getattr(drive_config, "DRIVE_OAUTH_TOKEN", "token_drive.json"))

    creds = None

    # 1) an existing cached token (env inline JSON preferred, else on disk).
    token_info = _read_json_source(token_env, drive_config.DRIVE_OAUTH_TOKEN_ENV)
    if token_info is None and token_path.exists():
        token_info = json.loads(token_path.read_text(encoding="utf-8"))
    if token_info is not None:
        creds = UserCredentials.from_authorized_user_info(token_info, scopes)

    # Refresh a stale token without any user interaction.
    if creds and creds.expired and creds.refresh_token:
        try:
            creds.refresh(GoogleAuthRequest())
            _save_user_token(creds, token_path)
        except Exception as error:  # noqa: BLE001 - fall through to re-auth
            logger.warning("OAuth token refresh failed (%s); re-authorizing.", error)
            creds = None

    if creds and creds.valid:
        return creds

    # 2) no usable token -> run the client-secret consent flow (browser).
    client_env = os.getenv(
        getattr(drive_config, "DRIVE_OAUTH_CLIENT_SECRET_ENV", "")
    )
    client_secret_setting = client_env or getattr(
        drive_config, "DRIVE_OAUTH_CLIENT_SECRET", None
    )
    # A missing client-secret file means OAuth simply isn't set up yet; fall
    # through to the service-account fallback rather than hard-failing here.
    if (
        client_secret_setting
        and not client_secret_setting.strip().startswith("{")
        and not Path(client_secret_setting).exists()
    ):
        logger.info(
            "OAuth client secret '%s' not found; OAuth not configured.",
            client_secret_setting,
        )
        return None

    client_info = _read_json_source(
        client_secret_setting, drive_config.DRIVE_OAUTH_CLIENT_SECRET_ENV
    )
    if client_info is None:
        # OAuth not configured at all — let the caller try the service account.
        return None

    try:
        from google_auth_oauthlib.flow import InstalledAppFlow
    except ImportError as error:
        raise DriveError(
            "OAuth login needs the 'google-auth-oauthlib' package. Install it "
            "with: pip install google-auth-oauthlib"
        ) from error

    if not _can_open_browser():
        raise DriveError(
            "No cached OAuth token and no interactive browser available. "
            "Run this once on a machine with a browser to create "
            f"{token_path}, then provide it via {drive_config.DRIVE_OAUTH_TOKEN_ENV} "
            "(e.g. as a GitHub secret) for unattended runs."
        )

    flow = InstalledAppFlow.from_client_config(client_info, scopes)
    logger.info("Opening a browser for one-time Google Drive authorization...")
    creds = flow.run_local_server(port=0)
    _save_user_token(creds, token_path)
    logger.info("Authorization complete; token cached at %s.", token_path)
    return creds


def _save_user_token(creds, token_path: Path):
    """Persist the OAuth user token so later runs are unattended."""
    try:
        token_path.parent.mkdir(parents=True, exist_ok=True)
        token_path.write_text(creds.to_json(), encoding="utf-8")
    except Exception as error:  # noqa: BLE001 - caching is best-effort
        logger.warning("Could not cache OAuth token to %s: %s", token_path, error)


def _can_open_browser() -> bool:
    """True when a browser-based consent flow can realistically run.

    CI (GitHub Actions sets CI=true) and headless environments cannot, so
    we refuse rather than hang waiting on a redirect that never comes.
    """
    if os.getenv("CI") or os.getenv("GITHUB_ACTIONS"):
        return False
    try:
        import webbrowser
        return webbrowser.get() is not None
    except Exception:  # noqa: BLE001
        return False


def _load_service_account_credentials():
    """Build service-account credentials from the configured env var.

    Accepts the raw JSON string or a path to a JSON key file. Returns None
    when the env var is unset so the caller can report a combined error.
    """
    raw = os.getenv(drive_config.SERVICE_ACCOUNT_ENV)
    if not raw:
        return None

    info = _read_json_source(raw, drive_config.SERVICE_ACCOUNT_ENV)
    return service_account.Credentials.from_service_account_info(
        info, scopes=drive_config.DRIVE_SCOPES
    )


def _load_credentials():
    """Return Drive credentials, preferring OAuth user creds.

    OAuth user credentials make every new file owned by you, which is
    required on a personal Gmail Drive (a service account has no storage
    quota there and cannot create files). The service account is kept as a
    fallback for setups where it still works (e.g. Shared Drives).
    """
    oauth = _load_oauth_credentials()
    if oauth is not None:
        return oauth

    service = _load_service_account_credentials()
    if service is not None:
        logger.info("Using service-account credentials (OAuth not configured).")
        return service

    raise DriveError(
        "No Drive credentials found. Set up OAuth (recommended for personal "
        f"Gmail): download a Desktop OAuth client to "
        f"'{drive_config.DRIVE_OAUTH_CLIENT_SECRET}' and run once to authorize; "
        f"or set {drive_config.SERVICE_ACCOUNT_ENV} for a service account."
    )


class DriveClient:
    """Minimal Drive helper scoped to the operations the sync needs."""

    def __init__(self, service=None):
        if service is not None:
            # Injected service (used by tests / mocks).
            self.service = service
        else:
            credentials = _load_credentials()
            # cache_discovery=False avoids a noisy warning on some setups.
            self.service = build(
                "drive", "v3", credentials=credentials, cache_discovery=False
            )

    # ---- lookup ------------------------------------------------

    def find_file(self, folder_id: str, name: str):
        """Return the id of a non-trashed file named `name` in `folder_id`.

        Returns None if not found. Raises DriveError on more than one
        match, since an ambiguous target would make appends unsafe.
        """
        safe_name = name.replace("'", "\\'")
        query = (
            f"name = '{safe_name}' and "
            f"'{folder_id}' in parents and trashed = false"
        )
        try:
            response = self.service.files().list(
                q=query,
                spaces="drive",
                fields="files(id, name)",
                supportsAllDrives=True,
                includeItemsFromAllDrives=True,
            ).execute()
        except HttpError as error:
            raise DriveError(f"find_file failed for {name}: {error}") from error

        files = response.get("files", [])
        if not files:
            return None
        if len(files) > 1:
            raise DriveError(
                f"Ambiguous: {len(files)} files named '{name}' in folder "
                f"{folder_id}. Resolve the duplicates in Drive."
            )
        return files[0]["id"]

    # ---- download ----------------------------------------------

    def download_file(self, file_id: str, destination: Path):
        """Download a file's bytes to a local path."""
        destination = Path(destination)
        destination.parent.mkdir(parents=True, exist_ok=True)

        request = self.service.files().get_media(
            fileId=file_id, supportsAllDrives=True
        )
        with destination.open("wb") as handle:
            downloader = MediaIoBaseDownload(handle, request)
            done = False
            while not done:
                _status, done = downloader.next_chunk()

        return destination

    # ---- upload / replace --------------------------------------

    @staticmethod
    def _drive_bytes_to_completion(request, description: str):
        """Drive a resumable upload request to completion.

        With resumable=True a single request.execute() only opens the
        upload session and returns None without transferring any bytes.
        next_chunk() must be called repeatedly until it returns a
        response, otherwise the file content is never actually uploaded.
        """
        try:
            response = None
            while response is None:
                _status, response = request.next_chunk()
        except HttpError as error:
            raise DriveError(f"{description} failed: {error}") from error

        if not response:
            raise DriveError(
                f"{description} failed: Drive returned no response after "
                "the upload completed."
            )
        return response

    def replace_file(self, file_id: str, source: Path):
        """Overwrite the content of an existing Drive file (same id)."""
        source = Path(source)
        media = MediaFileUpload(
            str(source), mimetype=_guess_mimetype(source), resumable=True
        )
        request = self.service.files().update(
            fileId=file_id,
            media_body=media,
            fields="id",
            supportsAllDrives=True,
        )
        self._drive_bytes_to_completion(request, f"replace_file {file_id}")
        return file_id

    def upload_file(self, folder_id: str, name: str, source: Path):
        """Create a new file named `name` in `folder_id`."""
        source = Path(source)
        metadata = {"name": name, "parents": [folder_id]}
        media = MediaFileUpload(
            str(source), mimetype=_guess_mimetype(source), resumable=True
        )
        request = self.service.files().create(
            body=metadata,
            media_body=media,
            fields="id",
            supportsAllDrives=True,
        )
        created = self._drive_bytes_to_completion(
            request, f"upload_file {name}"
        )
        return created["id"]

    def upsert_file(self, folder_id: str, name: str, source: Path):
        """Replace the file if it already exists, otherwise create it.

        Returns (file_id, created) where created is True for a new file.
        """
        existing = self.find_file(folder_id, name)
        if existing:
            self.replace_file(existing, source)
            return existing, False
        new_id = self.upload_file(folder_id, name, source)
        return new_id, True

    # ---- misc --------------------------------------------------

    def read_text(self, folder_id: str, name: str):
        """Return a small text file's contents, or None if absent.

        Used for the .dates.json sidecars. Kept separate from
        download_file so callers can treat "missing sidecar" as "no dates
        ingested yet".
        """
        file_id = self.find_file(folder_id, name)
        if not file_id:
            return None
        buffer = io.BytesIO()
        request = self.service.files().get_media(
            fileId=file_id, supportsAllDrives=True
        )
        downloader = MediaIoBaseDownload(buffer, request)
        done = False
        while not done:
            _status, done = downloader.next_chunk()
        return buffer.getvalue().decode("utf-8")
