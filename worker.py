#!/usr/bin/env python3
"""
worker.py - High-Performance Lightweight Storage Node

A single-file Flask application designed to run as a distributed storage
worker node on memory-constrained environments (500MB RAM, Render Free Tier).

Features:
    - Stream-based file I/O to minimize memory footprint
    - Automatic LRU cleanup when storage limits are reached
    - Health monitoring with disk usage reporting
    - Secure filename handling
    - HMAC-based authentication for inter-service communication

Author: Expert Python Backend Developer
License: MIT
"""

import os
import sys
import time
import json
import shutil
import hashlib
import hmac
import logging
import signal
import threading
from pathlib import Path
from functools import wraps
from datetime import datetime, timezone

from flask import (
    Flask,
    request,
    jsonify,
    send_from_directory,
    Response,
    abort,
    stream_with_context,
)
from werkzeug.utils import secure_filename

# =============================================================================
# CONFIGURATION
# =============================================================================

class Config:
    """Centralized configuration with environment variable overrides."""

    # Storage
    DATA_DIR = os.environ.get("DATA_DIR", "data_chunks")
    
    # Storage limits (in bytes)
    # Conservative limit: 400MB out of 500MB total RAM/disk budget
    MAX_STORAGE_BYTES = int(os.environ.get("MAX_STORAGE_MB", "400")) * 1024 * 1024
    
    # Cleanup triggers when usage exceeds this percentage of MAX_STORAGE_BYTES
    CLEANUP_THRESHOLD_PERCENT = float(os.environ.get("CLEANUP_THRESHOLD", "85"))
    
    # Target percentage after cleanup runs
    CLEANUP_TARGET_PERCENT = float(os.environ.get("CLEANUP_TARGET", "70"))
    
    # Maximum single chunk size: 50MB default
    MAX_CHUNK_SIZE = int(os.environ.get("MAX_CHUNK_MB", "50")) * 1024 * 1024
    
    # Stream buffer size for reading/writing files (8KB - memory efficient)
    STREAM_BUFFER_SIZE = int(os.environ.get("STREAM_BUFFER_KB", "8")) * 1024
    
    # Authentication
    AUTH_TOKEN = os.environ.get("WORKER_AUTH_TOKEN", "")
    
    # Server
    HOST = os.environ.get("HOST", "0.0.0.0")
    PORT = int(os.environ.get("PORT", "10000"))
    DEBUG = os.environ.get("FLASK_DEBUG", "false").lower() == "true"
    
    # Worker identification
    WORKER_ID = os.environ.get("WORKER_ID", f"worker-{os.getpid()}")
    
    # Logging
    LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO").upper()


# =============================================================================
# LOGGING SETUP
# =============================================================================

def setup_logging(level: str) -> logging.Logger:
    """Configure structured logging with minimal memory overhead."""
    logger = logging.getLogger("worker")
    logger.setLevel(getattr(logging, level, logging.INFO))

    # Avoid duplicate handlers on reload
    if logger.handlers:
        logger.handlers.clear()

    handler = logging.StreamHandler(sys.stdout)
    handler.setLevel(getattr(logging, level, logging.INFO))

    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)

    return logger


logger = setup_logging(Config.LOG_LEVEL)


# =============================================================================
# STORAGE MANAGER
# =============================================================================

class StorageManager:
    """
    Thread-safe storage manager with LRU eviction policy.
    
    Handles all file I/O using streaming to minimize memory usage.
    Tracks file metadata for intelligent cleanup decisions.
    """

    def __init__(self, data_dir: str, max_bytes: int, buffer_size: int):
        self.data_dir = Path(data_dir)
        self.max_bytes = max_bytes
        self.buffer_size = buffer_size
        self._lock = threading.Lock()
        self._access_times: dict[str, float] = {}

        # Ensure storage directory exists
        self.data_dir.mkdir(parents=True, exist_ok=True)
        
        # Index existing files on startup
        self._rebuild_access_index()
        
        logger.info(
            "StorageManager initialized | dir=%s | max=%dMB | buffer=%dKB",
            self.data_dir,
            self.max_bytes // (1024 * 1024),
            self.buffer_size // 1024,
        )

    def _rebuild_access_index(self) -> None:
        """Rebuild access time index from filesystem metadata."""
        for filepath in self.data_dir.iterdir():
            if filepath.is_file():
                # Use modification time as proxy for last access
                try:
                    stat = filepath.stat()
                    self._access_times[filepath.name] = stat.st_mtime
                except OSError:
                    pass

    def get_storage_usage(self) -> int:
        """Calculate total bytes used in storage directory."""
        total = 0
        try:
            for filepath in self.data_dir.iterdir():
                if filepath.is_file():
                    try:
                        total += filepath.stat().st_size
                    except OSError:
                        continue
        except OSError:
            pass
        return total

    def get_disk_info(self) -> dict:
        """Get comprehensive disk usage information."""
        usage = self.get_storage_usage()
        try:
            disk = shutil.disk_usage(str(self.data_dir))
            disk_total = disk.total
            disk_free = disk.free
        except OSError:
            disk_total = 0
            disk_free = 0

        return {
            "storage_used_bytes": usage,
            "storage_used_mb": round(usage / (1024 * 1024), 2),
            "storage_limit_mb": round(self.max_bytes / (1024 * 1024), 2),
            "storage_usage_percent": round((usage / self.max_bytes) * 100, 2) if self.max_bytes > 0 else 0,
            "disk_total_mb": round(disk_total / (1024 * 1024), 2),
            "disk_free_mb": round(disk_free / (1024 * 1024), 2),
        }

    def list_chunks(self) -> list[dict]:
        """List all stored chunks with metadata."""
        chunks = []
        try:
            for filepath in sorted(self.data_dir.iterdir()):
                if filepath.is_file():
                    try:
                        stat = filepath.stat()
                        chunks.append({
                            "filename": filepath.name,
                            "size_bytes": stat.st_size,
                            "size_mb": round(stat.st_size / (1024 * 1024), 4),
                            "modified": datetime.fromtimestamp(
                                stat.st_mtime, tz=timezone.utc
                            ).isoformat(),
                            "last_accessed": datetime.fromtimestamp(
                                self._access_times.get(filepath.name, stat.st_mtime),
                                tz=timezone.utc,
                            ).isoformat(),
                        })
                    except OSError:
                        continue
        except OSError:
            pass
        return chunks

    def chunk_exists(self, filename: str) -> bool:
        """Check if a chunk exists in storage."""
        return (self.data_dir / filename).is_file()

    def get_chunk_path(self, filename: str) -> Path | None:
        """Get the full path to a chunk, updating access time."""
        filepath = self.data_dir / filename
        if filepath.is_file():
            with self._lock:
                self._access_times[filename] = time.time()
            return filepath
        return None

    def save_chunk_streamed(self, file_stream, filename: str) -> dict:
        """
        Save a file chunk using streaming I/O.
        
        Reads the incoming stream in small buffer-sized pieces to avoid
        loading the entire file into memory at once.
        
        Returns:
            dict with file metadata including checksum
            
        Raises:
            StorageFullError: If storage limit would be exceeded
            FileTooLargeError: If chunk exceeds max chunk size
        """
        safe_filename = secure_filename(filename)
        if not safe_filename:
            raise ValueError("Invalid filename after sanitization")

        filepath = self.data_dir / safe_filename

        # Run cleanup if needed before saving
        self._auto_cleanup_if_needed()

        # Stream-write with size tracking and checksum computation
        hasher = hashlib.md5()
        bytes_written = 0
        temp_path = filepath.with_suffix(filepath.suffix + ".tmp")

        try:
            with open(temp_path, "wb") as f:
                while True:
                    chunk = file_stream.read(self.buffer_size)
                    if not chunk:
                        break

                    bytes_written += len(chunk)

                    # Check single file size limit
                    if bytes_written > Config.MAX_CHUNK_SIZE:
                        raise FileTooLargeError(
                            f"Chunk exceeds maximum size of "
                            f"{Config.MAX_CHUNK_SIZE // (1024 * 1024)}MB"
                        )

                    # Check total storage limit
                    current_usage = self.get_storage_usage()
                    if current_usage + bytes_written > self.max_bytes:
                        # Try emergency cleanup
                        self._emergency_cleanup(bytes_written)
                        # Re-check
                        current_usage = self.get_storage_usage()
                        if current_usage + bytes_written > self.max_bytes:
                            raise StorageFullError(
                                "Storage limit reached even after cleanup"
                            )

                    hasher.update(chunk)
                    f.write(chunk)

            # Atomic rename: temp -> final
            temp_path.replace(filepath)

            with self._lock:
                self._access_times[safe_filename] = time.time()

            logger.info(
                "Chunk saved | file=%s | size=%d bytes | md5=%s",
                safe_filename,
                bytes_written,
                hasher.hexdigest(),
            )

            return {
                "filename": safe_filename,
                "size_bytes": bytes_written,
                "size_mb": round(bytes_written / (1024 * 1024), 4),
                "md5": hasher.hexdigest(),
                "stored_at": datetime.now(timezone.utc).isoformat(),
            }

        except (StorageFullError, FileTooLargeError):
            # Clean up temp file on failure
            if temp_path.exists():
                try:
                    temp_path.unlink()
                except OSError:
                    pass
            raise

        except Exception as e:
            # Clean up temp file on unexpected failure
            if temp_path.exists():
                try:
                    temp_path.unlink()
                except OSError:
                    pass
            logger.error("Failed to save chunk %s: %s", safe_filename, str(e))
            raise

    def delete_chunk(self, filename: str) -> bool:
        """Delete a specific chunk from storage."""
        filepath = self.data_dir / filename
        try:
            if filepath.is_file():
                filepath.unlink()
                with self._lock:
                    self._access_times.pop(filename, None)
                logger.info("Chunk deleted | file=%s", filename)
                return True
        except OSError as e:
            logger.error("Failed to delete chunk %s: %s", filename, str(e))
        return False

    def _auto_cleanup_if_needed(self) -> None:
        """
        Trigger LRU cleanup if storage usage exceeds threshold.
        
        Uses Least Recently Used (LRU) eviction: the chunks accessed
        longest ago are deleted first.
        """
        usage = self.get_storage_usage()
        threshold = self.max_bytes * (Config.CLEANUP_THRESHOLD_PERCENT / 100)

        if usage < threshold:
            return

        logger.warning(
            "Storage threshold reached (%.1f%%) — initiating LRU cleanup",
            (usage / self.max_bytes) * 100,
        )
        self._run_lru_cleanup()

    def _emergency_cleanup(self, needed_bytes: int) -> None:
        """Aggressive cleanup to free specific amount of space."""
        logger.warning(
            "Emergency cleanup triggered — need %d bytes freed", needed_bytes
        )
        self._run_lru_cleanup(target_free_bytes=needed_bytes)

    def _run_lru_cleanup(self, target_free_bytes: int | None = None) -> None:
        """
        Execute LRU eviction to bring storage under target level.
        
        Args:
            target_free_bytes: If set, free at least this many bytes.
                             If None, reduce to CLEANUP_TARGET_PERCENT.
        """
        with self._lock:
            if target_free_bytes is not None:
                target_usage = self.get_storage_usage() - target_free_bytes
            else:
                target_usage = self.max_bytes * (Config.CLEANUP_TARGET_PERCENT / 100)

            # Build list of (filename, access_time, size) sorted by access time (oldest first)
            file_info = []
            for filepath in self.data_dir.iterdir():
                if filepath.is_file() and not filepath.name.endswith(".tmp"):
                    try:
                        size = filepath.stat().st_size
                        access_time = self._access_times.get(
                            filepath.name, 0
                        )
                        file_info.append((filepath.name, access_time, size))
                    except OSError:
                        continue

            # Sort by access time ascending (least recently used first)
            file_info.sort(key=lambda x: x[1])

            current_usage = self.get_storage_usage()
            deleted_count = 0
            freed_bytes = 0

            for filename, access_time, size in file_info:
                if current_usage <= target_usage:
                    break

                filepath = self.data_dir / filename
                try:
                    filepath.unlink()
                    self._access_times.pop(filename, None)
                    current_usage -= size
                    freed_bytes += size
                    deleted_count += 1
                    logger.info(
                        "LRU evicted | file=%s | size=%d bytes | last_access=%.0f",
                        filename,
                        size,
                        access_time,
                    )
                except OSError as e:
                    logger.error("Failed to evict %s: %s", filename, str(e))

            if deleted_count > 0:
                logger.info(
                    "Cleanup complete | deleted=%d files | freed=%.2fMB",
                    deleted_count,
                    freed_bytes / (1024 * 1024),
                )

    def cleanup_temp_files(self) -> int:
        """Remove any leftover temporary files from interrupted uploads."""
        count = 0
        for filepath in self.data_dir.iterdir():
            if filepath.is_file() and filepath.name.endswith(".tmp"):
                try:
                    filepath.unlink()
                    count += 1
                except OSError:
                    pass
        if count:
            logger.info("Cleaned up %d temporary files", count)
        return count


# =============================================================================
# CUSTOM EXCEPTIONS
# =============================================================================

class StorageFullError(Exception):
    """Raised when storage capacity is exhausted."""
    pass


class FileTooLargeError(Exception):
    """Raised when a single chunk exceeds the maximum allowed size."""
    pass


# =============================================================================
# FLASK APPLICATION FACTORY
# =============================================================================

def create_app(config: Config | None = None) -> Flask:
    """
    Application factory pattern for the worker node.
    
    Creates and configures the Flask app with all routes and middleware.
    """
    if config is None:
        config = Config()

    app = Flask(__name__)
    app.config["MAX_CONTENT_LENGTH"] = config.MAX_CHUNK_SIZE + 1024  # Small overhead

    # Initialize storage manager
    storage = StorageManager(
        data_dir=config.DATA_DIR,
        max_bytes=config.MAX_STORAGE_BYTES,
        buffer_size=config.STREAM_BUFFER_SIZE,
    )

    # Clean up any temp files from previous runs
    storage.cleanup_temp_files()

    # Track server start time
    start_time = time.time()

    # -----------------------------------------------------------------
    # MIDDLEWARE / AUTH
    # -----------------------------------------------------------------

    def require_auth(f):
        """
        Decorator to enforce HMAC token authentication.
        
        Skips auth if WORKER_AUTH_TOKEN is not configured (development mode).
        """
        @wraps(f)
        def decorated(*args, **kwargs):
            if not config.AUTH_TOKEN:
                return f(*args, **kwargs)

            token = request.headers.get("X-Worker-Token", "")
            if not hmac.compare_digest(token, config.AUTH_TOKEN):
                logger.warning(
                    "Unauthorized access attempt from %s to %s",
                    request.remote_addr,
                    request.path,
                )
                return jsonify({
                    "error": "Unauthorized",
                    "message": "Invalid or missing authentication token",
                }), 401

            return f(*args, **kwargs)
        return decorated

    # -----------------------------------------------------------------
    # ERROR HANDLERS
    # -----------------------------------------------------------------

    @app.errorhandler(404)
    def not_found(error):
        return jsonify({
            "error": "Not Found",
            "message": "The requested resource does not exist",
        }), 404

    @app.errorhandler(413)
    def request_too_large(error):
        return jsonify({
            "error": "Payload Too Large",
            "message": f"Maximum chunk size is {config.MAX_CHUNK_SIZE // (1024 * 1024)}MB",
        }), 413

    @app.errorhandler(500)
    def internal_error(error):
        logger.error("Internal server error: %s", str(error))
        return jsonify({
            "error": "Internal Server Error",
            "message": "An unexpected error occurred",
        }), 500

    # -----------------------------------------------------------------
    # ROUTES
    # -----------------------------------------------------------------

    @app.route("/", methods=["GET"])
    def index():
        """Root endpoint with basic worker information."""
        return jsonify({
            "service": "Storage Worker Node",
            "worker_id": config.WORKER_ID,
            "version": "1.0.0",
            "endpoints": {
                "upload": "POST /upload",
                "download": "GET /download/<filename>",
                "delete": "DELETE /delete/<filename>",
                "status": "GET /status",
                "health": "GET /health",
            },
        })

    @app.route("/health", methods=["GET"])
    def health():
        """
        Lightweight health check endpoint.
        
        Designed for load balancer / orchestrator health probes.
        Minimal processing to respond as fast as possible.
        """
        return jsonify({
            "status": "healthy",
            "worker_id": config.WORKER_ID,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }), 200

    @app.route("/status", methods=["GET"])
    def status():
        """
        Comprehensive status endpoint.
        
        Returns server status, disk usage, stored chunks list,
        and uptime information.
        """
        disk_info = storage.get_disk_info()
        chunks = storage.list_chunks()
        uptime_seconds = time.time() - start_time

        return jsonify({
            "status": "online",
            "worker_id": config.WORKER_ID,
            "uptime_seconds": round(uptime_seconds, 2),
            "uptime_human": _format_uptime(uptime_seconds),
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "disk_usage": disk_info,
            "chunks": {
                "count": len(chunks),
                "files": chunks,
            },
            "config": {
                "max_storage_mb": config.MAX_STORAGE_BYTES // (1024 * 1024),
                "max_chunk_mb": config.MAX_CHUNK_SIZE // (1024 * 1024),
                "cleanup_threshold_percent": config.CLEANUP_THRESHOLD_PERCENT,
                "stream_buffer_kb": config.STREAM_BUFFER_SIZE // 1024,
            },
        })

    @app.route("/upload", methods=["POST"])
    @require_auth
    def upload():
        """
        Upload a file chunk using memory-efficient streaming.
        
        Accepts multipart/form-data with a 'file' field.
        The chunk is streamed directly to disk in small buffer-sized
        pieces, never loading the entire file into memory.
        
        Request:
            POST /upload
            Content-Type: multipart/form-data
            Body: file=<binary chunk data>
            
        Optional Headers:
            X-Worker-Token: Authentication token
            X-Chunk-Index: Chunk sequence number (for logging)
            
        Response:
            201: {"status": "stored", "chunk": {...metadata...}}
            400: Missing or invalid file
            413: Chunk too large
            507: Storage full
        """
        # Validate request has file
        if "file" not in request.files:
            return jsonify({
                "error": "Bad Request",
                "message": "No file field in request. Use 'file' as the field name.",
            }), 400

        file = request.files["file"]

        if file.filename is None or file.filename.strip() == "":
            return jsonify({
                "error": "Bad Request",
                "message": "No filename provided",
            }), 400

        chunk_index = request.headers.get("X-Chunk-Index", "N/A")
        logger.info(
            "Upload request | file=%s | chunk_index=%s | from=%s",
            file.filename,
            chunk_index,
            request.remote_addr,
        )

        try:
            # Stream the file to disk
            metadata = storage.save_chunk_streamed(file.stream, file.filename)

            return jsonify({
                "status": "stored",
                "message": "Chunk uploaded successfully",
                "chunk": metadata,
                "worker_id": config.WORKER_ID,
            }), 201

        except FileTooLargeError as e:
            return jsonify({
                "error": "Payload Too Large",
                "message": str(e),
            }), 413

        except StorageFullError as e:
            logger.error("Storage full: %s", str(e))
            return jsonify({
                "error": "Insufficient Storage",
                "message": str(e),
                "disk_usage": storage.get_disk_info(),
            }), 507

        except ValueError as e:
            return jsonify({
                "error": "Bad Request",
                "message": str(e),
            }), 400

        except Exception as e:
            logger.exception("Unexpected error during upload")
            return jsonify({
                "error": "Internal Server Error",
                "message": "Failed to store chunk",
            }), 500

    @app.route("/download/<filename>", methods=["GET"])
    @require_auth
    def download(filename: str):
        """
        Download a stored chunk by filename.
        
        Serves the file using Flask's send_from_directory which
        handles streaming efficiently via the underlying WSGI server.
        
        Args:
            filename: The name of the chunk to retrieve
            
        Response:
            200: Binary file stream
            404: Chunk not found
        """
        safe_filename = secure_filename(filename)
        if not safe_filename:
            return jsonify({
                "error": "Bad Request",
                "message": "Invalid filename",
            }), 400

        chunk_path = storage.get_chunk_path(safe_filename)
        if chunk_path is None:
            return jsonify({
                "error": "Not Found",
                "message": f"Chunk '{safe_filename}' not found",
            }), 404

        logger.info(
            "Download request | file=%s | from=%s",
            safe_filename,
            request.remote_addr,
        )

        return send_from_directory(
            directory=str(storage.data_dir.resolve()),
            path=safe_filename,
            as_attachment=True,
            download_name=safe_filename,
        )

    @app.route("/delete/<filename>", methods=["DELETE"])
    @require_auth
    def delete(filename: str):
        """
        Delete a specific chunk from storage.
        
        Args:
            filename: The name of the chunk to delete
            
        Response:
            200: Chunk deleted successfully
            404: Chunk not found
        """
        safe_filename = secure_filename(filename)
        if not safe_filename:
            return jsonify({
                "error": "Bad Request",
                "message": "Invalid filename",
            }), 400

        if not storage.chunk_exists(safe_filename):
            return jsonify({
                "error": "Not Found",
                "message": f"Chunk '{safe_filename}' not found",
            }), 404

        if storage.delete_chunk(safe_filename):
            return jsonify({
                "status": "deleted",
                "message": f"Chunk '{safe_filename}' removed successfully",
                "worker_id": config.WORKER_ID,
            }), 200
        else:
            return jsonify({
                "error": "Internal Server Error",
                "message": "Failed to delete chunk",
            }), 500

    @app.route("/cleanup", methods=["POST"])
    @require_auth
    def manual_cleanup():
        """
        Trigger manual storage cleanup.
        
        Forces LRU eviction to bring storage to target level.
        Useful for master server to proactively manage worker storage.
        """
        before = storage.get_disk_info()
        storage._run_lru_cleanup()
        storage.cleanup_temp_files()
        after = storage.get_disk_info()

        return jsonify({
            "status": "cleanup_complete",
            "before": before,
            "after": after,
            "freed_mb": round(
                before["storage_used_mb"] - after["storage_used_mb"], 2
            ),
        }), 200

    return app


# =============================================================================
# UTILITY FUNCTIONS
# =============================================================================

def _format_uptime(seconds: float) -> str:
    """Format uptime seconds into human-readable string."""
    days = int(seconds // 86400)
    hours = int((seconds % 86400) // 3600)
    minutes = int((seconds % 3600) // 60)
    secs = int(seconds % 60)

    parts = []
    if days > 0:
        parts.append(f"{days}d")
    if hours > 0:
        parts.append(f"{hours}h")
    if minutes > 0:
        parts.append(f"{minutes}m")
    parts.append(f"{secs}s")

    return " ".join(parts)


# =============================================================================
# GRACEFUL SHUTDOWN
# =============================================================================

def handle_shutdown(signum, frame):
    """Handle shutdown signals gracefully."""
    sig_name = signal.Signals(signum).name
    logger.info("Received %s — shutting down gracefully...", sig_name)
    sys.exit(0)


# =============================================================================
# ENTRY POINT
# =============================================================================

# Create the app instance at module level for WSGI servers (gunicorn, etc.)
app = create_app()

if __name__ == "__main__":
    # Register signal handlers for graceful shutdown
    signal.signal(signal.SIGTERM, handle_shutdown)
    signal.signal(signal.SIGINT, handle_shutdown)

    logger.info("=" * 60)
    logger.info("  Storage Worker Node Starting")
    logger.info("  Worker ID:    %s", Config.WORKER_ID)
    logger.info("  Host:         %s", Config.HOST)
    logger.info("  Port:         %s", Config.PORT)
    logger.info("  Data Dir:     %s", Config.DATA_DIR)
    logger.info("  Max Storage:  %dMB", Config.MAX_STORAGE_BYTES // (1024 * 1024))
    logger.info("  Max Chunk:    %dMB", Config.MAX_CHUNK_SIZE // (1024 * 1024))
    logger.info("  Buffer Size:  %dKB", Config.STREAM_BUFFER_SIZE // 1024)
    logger.info("  Auth:         %s", "Enabled" if Config.AUTH_TOKEN else "Disabled")
    logger.info("=" * 60)

    app.run(
        host=Config.HOST,
        port=Config.PORT,
        debug=Config.DEBUG,
        threaded=True,
    )