#!/usr/bin/env python3
"""
WebDataset → PIL Processing → R2 Upload Pipeline

从 WebDataset tar shards 流式读取图片，内存中完成：
- 去 alpha（合成到背景色）
- 等比缩放最长边 ≤ max_edge（只缩小不放大）
- WebP 编码（lossless 或 lossy）
- 直接上传到 Cloudflare R2

Usage:
    python wds_r2_pipeline.py --input /path/to/shards --pattern "*.tar" [options]

Author: AI Assistant
Date: 2026-01-23
"""

import os
import sys
import io
import json
import time
import tarfile
import argparse
import logging
import threading
import multiprocessing as mp
from pathlib import Path
from datetime import datetime
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from typing import Optional, Tuple, List, Dict, Any
from collections import deque

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError, NoCredentialsError
from PIL import Image, ImageOps, ExifTags
from tqdm import tqdm
from dotenv import load_dotenv

# ============================================================================
# Configuration & Constants
# ============================================================================

@dataclass
class PipelineConfig:
    """Pipeline configuration with defaults optimized for 64 vCPU / 250GB RAM"""
    # Input
    input_dir: str = "/mnt/e621/e621_2024/original"
    pattern: str = "*.tar"
    
    # Processing
    max_edge: int = 1024  # 最长边 ≤ 1024，等比缩放（只缩小不放大）
    bg_rgb: Tuple[int, int, int] = (255, 255, 255)
    lossless: bool = True
    webp_method: int = 4
    webp_quality: int = 80
    
    # Parallelism (tuned: 114 img/s @ 64% CPU with max_edge=1024)
    proc_workers: int = 64   # Full CPU cores for image processing
    upload_workers: int = 192  # High concurrency for R2 uploads
    max_inflight: int = 2048   # Optimal buffer for async upload backpressure
    
    # Checkpointing & Manifest
    checkpoint_file: str = "processed_shards.txt"
    manifest_file: str = "upload_manifest.jsonl"
    failed_images_log: str = "failed_images.log"
    failed_uploads_log: str = "failed_uploads.log"
    
    # R2 settings
    r2_prefix: str = ""
    underscore_to_slash: bool = False
    
    # Behavior
    force: bool = False
    dry_run: bool = False
    verbose: bool = False


# ============================================================================
# Logging Setup
# ============================================================================

def setup_logging(verbose: bool = False) -> logging.Logger:
    """Configure logging with file and console handlers"""
    log_dir = Path("logs")
    log_dir.mkdir(exist_ok=True)
    
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_file = log_dir / f"pipeline_{timestamp}.log"
    
    level = logging.DEBUG if verbose else logging.INFO
    
    logging.basicConfig(
        level=level,
        format='%(asctime)s - %(levelname)s - %(message)s',
        handlers=[
            logging.FileHandler(log_file, encoding='utf-8'),
            logging.StreamHandler(sys.stdout)
        ]
    )
    
    logger = logging.getLogger(__name__)
    logger.info(f"Logging to: {log_file}")
    return logger


# ============================================================================
# Image Processing Module
# ============================================================================

def process_one_image(
    img_bytes: bytes,
    max_edge: int = 1536,
    bg_rgb: Tuple[int, int, int] = (255, 255, 255),
    lossless: bool = True,
    method: int = 4,
    quality: int = 80
) -> bytes:
    """
    Process a single image: EXIF transpose, alpha removal, resize, WebP encode.
    
    Args:
        img_bytes: Raw image bytes
        max_edge: Maximum edge size (only downscale)
        bg_rgb: Background color for alpha compositing
        lossless: WebP lossless encoding
        method: WebP compression method (0-6)
        quality: WebP quality for lossy mode
    
    Returns:
        Processed WebP bytes
    
    Raises:
        Exception on processing failure
    """
    # Load image
    img = Image.open(io.BytesIO(img_bytes))
    
    # EXIF transpose (handle orientation)
    img = ImageOps.exif_transpose(img)
    
    # Handle alpha channel
    if img.mode in ('RGBA', 'LA', 'PA'):
        # Create background and composite
        background = Image.new('RGB', img.size, bg_rgb)
        if img.mode == 'LA':
            img = img.convert('RGBA')
        elif img.mode == 'PA':
            img = img.convert('RGBA')
        background.paste(img, mask=img.split()[-1])  # Use alpha as mask
        img = background
    elif img.mode == 'P':
        # Palette mode - check for transparency
        if 'transparency' in img.info:
            img = img.convert('RGBA')
            background = Image.new('RGB', img.size, bg_rgb)
            background.paste(img, mask=img.split()[-1])
            img = background
        else:
            img = img.convert('RGB')
    elif img.mode != 'RGB':
        # Convert other modes (L, 1, etc.) to RGB
        img = img.convert('RGB')
    
    # Resize if needed (only downscale)
    orig_w, orig_h = img.size
    max_dim = max(orig_w, orig_h)
    resized = False
    if max_dim > max_edge:
        # Use thumbnail for efficient downscaling
        img.thumbnail((max_edge, max_edge), Image.Resampling.LANCZOS)
        resized = True
    
    out_w, out_h = img.size
    
    # Encode to WebP
    output = io.BytesIO()
    if lossless:
        img.save(output, format='WEBP', lossless=True, method=method)
    else:
        img.save(output, format='WEBP', quality=quality, method=method)
    
    return output.getvalue()


@dataclass
class ImageMetadata:
    """Metadata for a processed image"""
    key: str
    orig_w: int
    orig_h: int
    out_w: int
    out_h: int
    resized: bool
    out_bytes: int
    lossless: bool


def process_one_image_with_meta(
    img_bytes: bytes,
    max_edge: int = 1024,
    bg_rgb: Tuple[int, int, int] = (255, 255, 255),
    lossless: bool = True,
    method: int = 4,
    quality: int = 80
) -> Tuple[bytes, int, int, int, int, bool]:
    """
    Process image and return bytes + metadata.
    
    Returns:
        (processed_bytes, orig_w, orig_h, out_w, out_h, resized)
    """
    # Load image
    img = Image.open(io.BytesIO(img_bytes))
    
    # EXIF transpose (handle orientation)
    img = ImageOps.exif_transpose(img)
    
    # Handle alpha channel
    if img.mode in ('RGBA', 'LA', 'PA'):
        background = Image.new('RGB', img.size, bg_rgb)
        if img.mode in ('LA', 'PA'):
            img = img.convert('RGBA')
        background.paste(img, mask=img.split()[-1])
        img = background
    elif img.mode == 'P':
        if 'transparency' in img.info:
            img = img.convert('RGBA')
            background = Image.new('RGB', img.size, bg_rgb)
            background.paste(img, mask=img.split()[-1])
            img = background
        else:
            img = img.convert('RGB')
    elif img.mode != 'RGB':
        img = img.convert('RGB')
    
    # Record original size
    orig_w, orig_h = img.size
    
    # Resize if needed (only downscale)
    resized = False
    if max(orig_w, orig_h) > max_edge:
        img.thumbnail((max_edge, max_edge), Image.Resampling.LANCZOS)
        resized = True
    
    out_w, out_h = img.size
    
    # Encode to WebP
    output = io.BytesIO()
    if lossless:
        img.save(output, format='WEBP', lossless=True, method=method)
    else:
        img.save(output, format='WEBP', quality=quality, method=method)
    
    return (output.getvalue(), orig_w, orig_h, out_w, out_h, resized)


def process_image_wrapper(args: Tuple[str, bytes, int, Tuple[int, int, int], bool, int, int]) -> Tuple[str, Optional[bytes], Optional[str]]:
    """
    Wrapper for multiprocessing - processes single image (legacy, no metadata).
    
    Args:
        args: (key, img_bytes, max_edge, bg_rgb, lossless, method, quality)
    
    Returns:
        (key, processed_bytes or None, error_message or None)
    """
    key, img_bytes, max_edge, bg_rgb, lossless, method, quality = args
    try:
        out_bytes = process_one_image(img_bytes, max_edge, bg_rgb, lossless, method, quality)
        return (key, out_bytes, None)
    except Exception as e:
        return (key, None, str(e))


def process_image_wrapper_with_meta(
    args: Tuple[str, bytes, int, Tuple[int, int, int], bool, int, int]
) -> Tuple[str, Optional[bytes], Optional[Dict[str, Any]], Optional[str]]:
    """
    Wrapper for multiprocessing - processes single image with metadata.
    
    Args:
        args: (key, img_bytes, max_edge, bg_rgb, lossless, method, quality)
    
    Returns:
        (key, processed_bytes or None, metadata_dict or None, error_message or None)
    """
    key, img_bytes, max_edge, bg_rgb, lossless, method, quality = args
    try:
        out_bytes, orig_w, orig_h, out_w, out_h, resized = process_one_image_with_meta(
            img_bytes, max_edge, bg_rgb, lossless, method, quality
        )
        meta = {
            'orig_w': orig_w,
            'orig_h': orig_h,
            'out_w': out_w,
            'out_h': out_h,
            'resized': resized,
            'out_bytes': len(out_bytes),
            'lossless': lossless,
        }
        return (key, out_bytes, meta, None)
    except Exception as e:
        return (key, None, None, str(e))


# ============================================================================
# R2 Upload Module
# ============================================================================

class R2Uploader:
    """Thread-safe R2 uploader with connection pooling"""
    
    def __init__(self, config: PipelineConfig, logger: logging.Logger):
        self.config = config
        self.logger = logger
        self.client = None
        self.bucket = None
        self._lock = threading.Lock()
        self._init_client()
    
    def _init_client(self):
        """Initialize boto3 S3 client for R2"""
        try:
            account_id = os.environ["R2_ACCOUNT_ID"]
            access_key = os.environ["R2_ACCESS_KEY_ID"]
            secret_key = os.environ["R2_SECRET_ACCESS_KEY"]
            self.bucket = os.environ["R2_BUCKET"]
            endpoint = os.environ.get(
                "R2_ENDPOINT", 
                f"https://{account_id}.r2.cloudflarestorage.com"
            )
            
            self.logger.info(f"Connecting to R2 bucket: {self.bucket}")
            
            self.client = boto3.client(
                "s3",
                endpoint_url=endpoint,
                aws_access_key_id=access_key,
                aws_secret_access_key=secret_key,
                region_name="auto",
                config=Config(
                    s3={"addressing_style": "virtual"},
                    signature_version="s3v4",
                    retries={
                        'max_attempts': 3,
                        'mode': 'standard'
                    },
                    max_pool_connections=self.config.upload_workers
                )
            )
            
            # Verify connection with head_bucket
            self.client.head_bucket(Bucket=self.bucket)
            self.logger.info("R2 connection verified successfully")
            
        except KeyError as e:
            self.logger.error(f"Missing environment variable: {e}")
            self.logger.error("Required: R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_BUCKET")
            sys.exit(1)
        except NoCredentialsError:
            self.logger.error("Invalid R2 credentials")
            sys.exit(1)
        except ClientError as e:
            self.logger.error(f"R2 connection failed: {e}")
            sys.exit(1)
    
    def make_key(self, original_key: str, ext: str = ".webp") -> str:
        """Generate R2 object key from original key"""
        key = original_key
        
        if self.config.underscore_to_slash:
            key = key.replace('_', '/')
        
        if self.config.r2_prefix:
            key = f"{self.config.r2_prefix.rstrip('/')}/{key}"
        
        return f"{key}{ext}"
    
    def upload_bytes(
        self, 
        key: str, 
        data: bytes, 
        content_type: str = "image/webp"
    ) -> Tuple[bool, Optional[str]]:
        """
        Upload bytes to R2 (overwrites if exists).
        
        Args:
            key: R2 object key
            data: Bytes to upload
            content_type: MIME type
        
        Returns:
            (success, error_message)
        """
        if self.config.dry_run:
            return (True, None)
        
        try:
            self.client.put_object(
                Bucket=self.bucket,
                Key=key,
                Body=data,
                ContentType=content_type
            )
            return (True, None)
        except ClientError as e:
            return (False, str(e))
        except Exception as e:
            return (False, str(e))
    
    def upload_with_retry(
        self, 
        key: str, 
        data: bytes, 
        content_type: str = "image/webp",
        max_retries: int = 3,
        backoff_base: float = 1.0
    ) -> Tuple[bool, Optional[str]]:
        """Upload with exponential backoff retry for transient errors"""
        last_error = None
        
        for attempt in range(max_retries):
            success, error = self.upload_bytes(key, data, content_type)
            if success:
                return (True, None)
            
            last_error = error
            
            # Check if error is retryable (5xx, timeout, connection errors)
            if any(x in str(error).lower() for x in ['timeout', '503', '502', '504', 'connection']):
                wait_time = backoff_base * (2 ** attempt)
                time.sleep(wait_time)
            else:
                # Non-retryable error
                break
        
        return (False, last_error)


# ============================================================================
# Shard Management & Checkpointing
# ============================================================================

class ShardManager:
    """Manages shard scanning and checkpoint persistence"""
    
    def __init__(self, config: PipelineConfig, logger: logging.Logger):
        self.config = config
        self.logger = logger
        self.processed_shards = set()
        self._load_checkpoint()
    
    def _load_checkpoint(self):
        """Load processed shards from checkpoint file"""
        checkpoint_path = Path(self.config.checkpoint_file)
        if checkpoint_path.exists() and not self.config.force:
            with open(checkpoint_path, 'r') as f:
                for line in f:
                    shard = line.strip()
                    if shard:
                        self.processed_shards.add(shard)
            self.logger.info(f"Loaded {len(self.processed_shards)} processed shards from checkpoint")
    
    def mark_completed(self, shard_name: str):
        """Mark shard as completed and persist to checkpoint"""
        self.processed_shards.add(shard_name)
        with open(self.config.checkpoint_file, 'a') as f:
            f.write(f"{shard_name}\n")
    
    def is_processed(self, shard_name: str) -> bool:
        """Check if shard has been processed"""
        return shard_name in self.processed_shards
    
    def scan_shards(self) -> List[Path]:
        """Scan input directory for tar files matching pattern"""
        import glob
        
        input_path = Path(self.config.input_dir)
        pattern = str(input_path / self.config.pattern)
        
        shards = sorted(glob.glob(pattern))
        self.logger.info(f"Found {len(shards)} shards matching pattern")
        
        # Filter out already processed
        pending = []
        for shard in shards:
            shard_name = Path(shard).name
            if self.is_processed(shard_name):
                self.logger.debug(f"Skipping already processed: {shard_name}")
            else:
                pending.append(Path(shard))
        
        self.logger.info(f"Pending shards: {len(pending)} (skipped {len(shards) - len(pending)})")
        return pending


# ============================================================================
# Failed Items Logger
# ============================================================================

class FailedItemsLogger:
    """Thread-safe logger for failed items"""
    
    def __init__(self, filepath: str):
        self.filepath = filepath
        self._lock = threading.Lock()
        # Write header
        with open(filepath, 'a') as f:
            f.write(f"\n# Session started: {datetime.now().isoformat()}\n")
    
    def log(self, shard: str, key: str, error: str):
        """Log a failed item"""
        with self._lock:
            with open(self.filepath, 'a') as f:
                f.write(f"{shard}\t{key}\t{error}\n")


# ============================================================================
# Manifest Logger (JSONL)
# ============================================================================

class ManifestLogger:
    """
    Thread-safe JSONL manifest logger for tracking all uploaded images.
    
    Records:
    - key: image ID (post_id)
    - shard: source tar file
    - r2_key: full R2 object key
    - orig_w, orig_h: original dimensions
    - out_w, out_h: output dimensions  
    - resized: whether image was downscaled
    - out_bytes: output file size in bytes
    - lossless: whether lossless encoding was used
    - uploaded: whether upload succeeded
    - ts: timestamp
    
    Format: JSONL (one JSON object per line, stream-friendly)
    Can be converted to Parquet after completion for efficient querying.
    """
    
    def __init__(self, filepath: str, buffer_size: int = 100):
        self.filepath = filepath
        self.buffer_size = buffer_size
        self._lock = threading.Lock()
        self._buffer: List[Dict[str, Any]] = []
        self._count = 0
        
        # Ensure file exists with header comment
        with open(filepath, 'a') as f:
            if f.tell() == 0:  # Empty file
                f.write(f"# Manifest started: {datetime.now().isoformat()}\n")
    
    def log(
        self,
        key: str,
        shard: str,
        r2_key: str,
        meta: Dict[str, Any],
        uploaded: bool,
        error: Optional[str] = None
    ):
        """Log a single image record"""
        record = {
            'key': key,
            'shard': shard,
            'r2_key': r2_key,
            'orig_w': meta.get('orig_w', 0),
            'orig_h': meta.get('orig_h', 0),
            'out_w': meta.get('out_w', 0),
            'out_h': meta.get('out_h', 0),
            'resized': meta.get('resized', False),
            'out_bytes': meta.get('out_bytes', 0),
            'lossless': meta.get('lossless', True),
            'uploaded': uploaded,
            'error': error,
            'ts': datetime.now().isoformat()
        }
        
        with self._lock:
            self._buffer.append(record)
            self._count += 1
            
            # Flush buffer when full
            if len(self._buffer) >= self.buffer_size:
                self._flush_buffer()
    
    def _flush_buffer(self):
        """Flush buffer to file (must be called with lock held)"""
        if not self._buffer:
            return
        
        with open(self.filepath, 'a') as f:
            for record in self._buffer:
                f.write(json.dumps(record, ensure_ascii=False) + '\n')
        
        self._buffer.clear()
    
    def flush(self):
        """Force flush any remaining buffered records"""
        with self._lock:
            self._flush_buffer()
    
    def get_count(self) -> int:
        """Get total records logged"""
        return self._count
    
    def close(self):
        """Flush and close the manifest"""
        self.flush()
    
    @staticmethod
    def to_parquet(jsonl_path: str, parquet_path: Optional[str] = None) -> str:
        """
        Convert JSONL manifest to Parquet format for efficient storage and querying.
        
        Requires: pip install pandas pyarrow
        
        Returns: path to created parquet file
        """
        try:
            import pandas as pd
        except ImportError:
            raise ImportError("pandas is required: pip install pandas pyarrow")
        
        if parquet_path is None:
            parquet_path = jsonl_path.replace('.jsonl', '.parquet')
        
        # Read JSONL (skip comment lines)
        records = []
        with open(jsonl_path, 'r') as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith('#'):
                    records.append(json.loads(line))
        
        df = pd.DataFrame(records)
        
        # Optimize dtypes
        if 'orig_w' in df.columns:
            df['orig_w'] = df['orig_w'].astype('int32')
            df['orig_h'] = df['orig_h'].astype('int32')
            df['out_w'] = df['out_w'].astype('int32')
            df['out_h'] = df['out_h'].astype('int32')
            df['out_bytes'] = df['out_bytes'].astype('int32')
        
        df.to_parquet(parquet_path, index=False, compression='zstd')
        
        return parquet_path


# ============================================================================
# Main Pipeline
# ============================================================================

class Pipeline:
    """Main pipeline orchestrating the entire workflow"""
    
    def __init__(self, config: PipelineConfig):
        self.config = config
        self.logger = setup_logging(config.verbose)
        
        # Load environment
        env_path = Path(__file__).parent.parent / '.env'
        if env_path.exists():
            load_dotenv(dotenv_path=env_path, override=True)
            self.logger.info(f"Loaded .env from {env_path}")
        else:
            load_dotenv(override=True)
        
        # Initialize components
        self.shard_manager = ShardManager(config, self.logger)
        self.uploader = R2Uploader(config, self.logger)
        self.failed_images = FailedItemsLogger(config.failed_images_log)
        self.failed_uploads = FailedItemsLogger(config.failed_uploads_log)
        self.manifest = ManifestLogger(config.manifest_file, buffer_size=100)
        
        # Statistics
        self.stats = {
            'total_shards': 0,
            'total_images': 0,
            'processed': 0,
            'uploaded': 0,
            'failed_process': 0,
            'failed_upload': 0
        }
    
    def read_tar_images(self, tar_path: Path) -> List[Tuple[str, bytes]]:
        """Read all images from a tar file"""
        images = []
        with tarfile.open(tar_path, 'r') as tf:
            for member in tf.getmembers():
                if member.isfile() and member.name.lower().endswith(('.webp', '.jpg', '.jpeg', '.png', '.gif')):
                    f = tf.extractfile(member)
                    if f:
                        # Extract key (filename without extension)
                        key = Path(member.name).stem
                        data = f.read()
                        images.append((key, data))
        return images
    
    def process_shard(self, shard_path: Path) -> Dict[str, Any]:
        """Process a single shard with parallel processing and uploading (reads tar internally)"""
        try:
            images = self.read_tar_images(shard_path)
        except Exception as e:
            self.logger.error(f"Failed to read shard {shard_path.name}: {e}")
            return {
                'name': shard_path.name, 'total': 0, 'processed': 0, 
                'uploaded': 0, 'failed_process': 0, 'failed_upload': 0,
                'start_time': time.time(), 'elapsed': 0, 'img_per_sec': 0
            }
        return self.process_shard_with_images(shard_path, images)
    
    def process_shard_with_images(self, shard_path: Path, images: List[Tuple[str, bytes]]) -> Dict[str, Any]:
        """Process a single shard with pre-loaded images (for prefetch optimization)"""
        shard_name = shard_path.name
        shard_stats = {
            'name': shard_name,
            'total': 0,
            'processed': 0,
            'uploaded': 0,
            'failed_process': 0,
            'failed_upload': 0,
            'start_time': time.time()
        }
        
        self.logger.info(f"Processing shard: {shard_name}")
        
        shard_stats['total'] = len(images)
        self.logger.info(f"  Loaded {len(images)} images")
        
        if not images:
            return shard_stats
        
        # Prepare processing args
        proc_args = [
            (key, data, self.config.max_edge, self.config.bg_rgb, 
             self.config.lossless, self.config.webp_method, self.config.webp_quality)
            for key, data in images
        ]
        
        # Create upload queue for backpressure control
        upload_queue = deque()
        upload_futures = {}
        
        # Progress bar for this shard
        pbar = tqdm(total=len(images), desc=f"  {shard_name}", unit="img", ncols=100)
        
        # Track metadata for manifest logging
        pending_manifests = {}  # upload_future -> (key, shard_name, r2_key, meta)
        
        # Process with ProcessPoolExecutor, upload with ThreadPoolExecutor
        with ProcessPoolExecutor(max_workers=self.config.proc_workers) as proc_executor:
            with ThreadPoolExecutor(max_workers=self.config.upload_workers) as upload_executor:
                # Submit all processing tasks - use new wrapper with metadata
                proc_futures = {
                    proc_executor.submit(process_image_wrapper_with_meta, args): args[0]
                    for args in proc_args
                }
                
                for future in as_completed(proc_futures):
                    key = proc_futures[future]
                    
                    try:
                        result_key, processed_bytes, meta, error = future.result()
                        
                        if error:
                            # Processing failed
                            self.failed_images.log(shard_name, key, error)
                            shard_stats['failed_process'] += 1
                            # Log failed processing to manifest
                            self.manifest.log(
                                key=key, shard=shard_name, r2_key='',
                                meta={'orig_w': 0, 'orig_h': 0, 'out_w': 0, 'out_h': 0, 
                                      'resized': False, 'out_bytes': 0, 'lossless': self.config.lossless},
                                uploaded=False, error=error
                            )
                            pbar.update(1)
                            continue
                        
                        shard_stats['processed'] += 1
                        
                        # Generate R2 key
                        r2_key = self.uploader.make_key(result_key)
                        
                        # Submit upload task
                        upload_future = upload_executor.submit(
                            self.uploader.upload_with_retry,
                            r2_key, processed_bytes
                        )
                        upload_futures[upload_future] = (result_key, r2_key)
                        pending_manifests[upload_future] = (key, shard_name, r2_key, meta)
                        
                        # Backpressure: if too many inflight, wait for some to complete
                        while len(upload_futures) >= self.config.max_inflight:
                            # Collect completed uploads
                            done_futures = [f for f in upload_futures if f.done()]
                            for done_f in done_futures:
                                orig_key, done_r2_key = upload_futures.pop(done_f)
                                manifest_info = pending_manifests.pop(done_f, None)
                                try:
                                    success, up_error = done_f.result()
                                    if success:
                                        shard_stats['uploaded'] += 1
                                        if manifest_info:
                                            self.manifest.log(
                                                key=manifest_info[0], shard=manifest_info[1],
                                                r2_key=manifest_info[2], meta=manifest_info[3],
                                                uploaded=True
                                            )
                                    else:
                                        self.failed_uploads.log(shard_name, done_r2_key, up_error)
                                        shard_stats['failed_upload'] += 1
                                        if manifest_info:
                                            self.manifest.log(
                                                key=manifest_info[0], shard=manifest_info[1],
                                                r2_key=manifest_info[2], meta=manifest_info[3],
                                                uploaded=False, error=up_error
                                            )
                                except Exception as e:
                                    self.failed_uploads.log(shard_name, done_r2_key, str(e))
                                    shard_stats['failed_upload'] += 1
                                    if manifest_info:
                                        self.manifest.log(
                                            key=manifest_info[0], shard=manifest_info[1],
                                            r2_key=manifest_info[2], meta=manifest_info[3],
                                            uploaded=False, error=str(e)
                                        )
                            
                            if len(upload_futures) >= self.config.max_inflight:
                                time.sleep(0.01)  # Brief sleep before retry
                        
                        pbar.update(1)
                        
                    except Exception as e:
                        self.failed_images.log(shard_name, key, str(e))
                        shard_stats['failed_process'] += 1
                        pbar.update(1)
                
                # Wait for remaining uploads
                for future in as_completed(upload_futures):
                    orig_key, r2_key = upload_futures[future]
                    manifest_info = pending_manifests.pop(future, None)
                    try:
                        success, error = future.result()
                        if success:
                            shard_stats['uploaded'] += 1
                            if manifest_info:
                                self.manifest.log(
                                    key=manifest_info[0], shard=manifest_info[1],
                                    r2_key=manifest_info[2], meta=manifest_info[3],
                                    uploaded=True
                                )
                        else:
                            self.failed_uploads.log(shard_name, r2_key, error)
                            shard_stats['failed_upload'] += 1
                            if manifest_info:
                                self.manifest.log(
                                    key=manifest_info[0], shard=manifest_info[1],
                                    r2_key=manifest_info[2], meta=manifest_info[3],
                                    uploaded=False, error=error
                                )
                    except Exception as e:
                        self.failed_uploads.log(shard_name, r2_key, str(e))
                        shard_stats['failed_upload'] += 1
                        if manifest_info:
                            self.manifest.log(
                                key=manifest_info[0], shard=manifest_info[1],
                                r2_key=manifest_info[2], meta=manifest_info[3],
                                uploaded=False, error=str(e)
                            )
        
        pbar.close()
        self.manifest.flush()  # Ensure all records are written
        
        shard_stats['elapsed'] = time.time() - shard_stats['start_time']
        shard_stats['img_per_sec'] = shard_stats['total'] / shard_stats['elapsed'] if shard_stats['elapsed'] > 0 else 0
        
        self.logger.info(
            f"  Completed: {shard_stats['uploaded']}/{shard_stats['total']} uploaded, "
            f"{shard_stats['failed_process']} process failures, "
            f"{shard_stats['failed_upload']} upload failures, "
            f"{shard_stats['elapsed']:.1f}s ({shard_stats['img_per_sec']:.1f} img/s)"
        )
        
        return shard_stats
    
    def run(self):
        """Run the full pipeline"""
        start_time = time.time()
        
        self.logger.info("=" * 60)
        self.logger.info("WebDataset → R2 Upload Pipeline")
        self.logger.info("=" * 60)
        self.logger.info(f"Input directory: {self.config.input_dir}")
        self.logger.info(f"Pattern: {self.config.pattern}")
        self.logger.info(f"Max edge: {self.config.max_edge}")
        self.logger.info(f"Process workers: {self.config.proc_workers}")
        self.logger.info(f"Upload workers: {self.config.upload_workers}")
        self.logger.info(f"Max inflight: {self.config.max_inflight}")
        self.logger.info(f"Lossless: {self.config.lossless}")
        self.logger.info(f"WebP method: {self.config.webp_method}")
        self.logger.info(f"Dry run: {self.config.dry_run}")
        self.logger.info("-" * 60)
        
        # Scan for shards
        shards = self.shard_manager.scan_shards()
        
        if not shards:
            self.logger.info("No pending shards to process")
            return
        
        self.stats['total_shards'] = len(shards)
        
        # Pre-fetch next shard in background to eliminate read latency
        prefetch_executor = ThreadPoolExecutor(max_workers=1)
        prefetch_future = None
        next_images = None
        
        # Process each shard with prefetching
        for i, shard_path in enumerate(shards):
            # If we have prefetched images, use them; otherwise read now
            if next_images is not None:
                images = next_images
                next_images = None
            else:
                images = self.read_tar_images(shard_path)
            
            # Start prefetching next shard while processing current
            if i + 1 < len(shards):
                next_shard_path = shards[i + 1]
                prefetch_future = prefetch_executor.submit(self.read_tar_images, next_shard_path)
            
            # Process current shard with pre-loaded images
            shard_stats = self.process_shard_with_images(shard_path, images)
            
            # Collect prefetched images for next iteration
            if prefetch_future is not None:
                try:
                    next_images = prefetch_future.result()
                except Exception as e:
                    self.logger.warning(f"Prefetch failed: {e}")
                    next_images = None
                prefetch_future = None
            
            # Update global stats
            self.stats['total_images'] += shard_stats['total']
            self.stats['processed'] += shard_stats['processed']
            self.stats['uploaded'] += shard_stats['uploaded']
            self.stats['failed_process'] += shard_stats['failed_process']
            self.stats['failed_upload'] += shard_stats['failed_upload']
            
            # Mark as completed
            if shard_stats['failed_process'] == 0 and shard_stats['failed_upload'] == 0:
                self.shard_manager.mark_completed(shard_path.name)
            elif shard_stats['uploaded'] > 0:
                # Partial success - still mark as done to avoid re-upload
                # Failed items are logged for separate retry
                self.shard_manager.mark_completed(shard_path.name)
        
        prefetch_executor.shutdown(wait=False)
        
        # Final summary
        elapsed = time.time() - start_time
        self.logger.info("=" * 60)
        self.logger.info("Pipeline Complete")
        self.logger.info("=" * 60)
        self.logger.info(f"Total shards: {self.stats['total_shards']}")
        self.logger.info(f"Total images: {self.stats['total_images']}")
        self.logger.info(f"Processed: {self.stats['processed']}")
        self.logger.info(f"Uploaded: {self.stats['uploaded']}")
        self.logger.info(f"Failed (process): {self.stats['failed_process']}")
        self.logger.info(f"Failed (upload): {self.stats['failed_upload']}")
        self.logger.info(f"Total time: {elapsed:.1f}s")
        if self.stats['total_images'] > 0:
            self.logger.info(f"Average: {self.stats['total_images']/elapsed:.1f} img/s")
        
        success_rate = (self.stats['uploaded'] / self.stats['total_images'] * 100 
                        if self.stats['total_images'] > 0 else 0)
        self.logger.info(f"Success rate: {success_rate:.1f}%")
        
        # Finalize manifest
        self.manifest.close()
        self.logger.info(f"Manifest saved: {self.config.manifest_file} ({self.manifest.get_count()} records)")
        
        # Offer to retry failed uploads
        total_failed = self.stats['failed_upload'] + self.stats['failed_process']
        if total_failed > 0:
            self._offer_retry_failed()
    
    def _parse_failed_log(self, log_path: str) -> List[Tuple[str, str]]:
        """Parse failed log and return list of (shard, key) tuples"""
        failed = []
        try:
            with open(log_path, 'r') as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith('#'):
                        continue
                    parts = line.split('\t')
                    if len(parts) >= 2:
                        shard = parts[0]
                        key = parts[1].replace('.webp', '')
                        failed.append((shard, key))
        except FileNotFoundError:
            pass
        return failed
    
    def _retry_single_upload(self, shard_path: Path, key: str) -> bool:
        """Retry a single failed upload"""
        try:
            with tarfile.open(shard_path, 'r') as tf:
                for m in tf.getmembers():
                    if m.isfile() and Path(m.name).stem == key:
                        f = tf.extractfile(m)
                        if f is None:
                            return False
                        data = f.read()
                        
                        # Process
                        out_bytes = process_one_image(
                            data, 
                            max_edge=self.config.max_edge,
                            bg_rgb=self.config.bg_rgb,
                            lossless=self.config.lossless
                        )
                        
                        # Upload with more retries
                        r2_key = self.uploader.make_key(key)
                        success, error = self.uploader.upload_with_retry(r2_key, out_bytes, max_retries=5)
                        return success
        except Exception as e:
            self.logger.error(f"Retry error for {key}: {e}")
        return False
    
    def _offer_retry_failed(self):
        """Interactive prompt to retry failed uploads"""
        # Collect failed items
        failed_uploads = self._parse_failed_log(self.config.failed_uploads_log)
        failed_images = self._parse_failed_log(self.config.failed_images_log)
        
        total_failed = len(failed_uploads) + len(failed_images)
        if total_failed == 0:
            return
        
        self.logger.info("")
        self.logger.info("=" * 60)
        self.logger.info(f"Found {len(failed_uploads)} failed uploads, {len(failed_images)} failed processing")
        
        # Ask user
        try:
            response = input(f"\nRetry {total_failed} failed items? [y/N]: ").strip().lower()
        except (EOFError, KeyboardInterrupt):
            print()
            return
        
        if response not in ('y', 'yes'):
            self.logger.info("Skipping retry")
            return
        
        # Retry failed uploads
        retry_success = 0
        retry_fail = 0
        
        if failed_uploads:
            self.logger.info(f"Retrying {len(failed_uploads)} failed uploads...")
            for shard, key in failed_uploads:
                shard_path = Path(self.config.input_dir) / shard
                if not shard_path.exists():
                    self.logger.warning(f"  Shard not found: {shard}")
                    retry_fail += 1
                    continue
                
                if self._retry_single_upload(shard_path, key):
                    self.logger.info(f"  ✓ {key}")
                    retry_success += 1
                else:
                    self.logger.warning(f"  ✗ {key}")
                    retry_fail += 1
        
        # Retry failed processing
        if failed_images:
            self.logger.info(f"Retrying {len(failed_images)} failed processing...")
            for shard, key in failed_images:
                shard_path = Path(self.config.input_dir) / shard
                if not shard_path.exists():
                    self.logger.warning(f"  Shard not found: {shard}")
                    retry_fail += 1
                    continue
                
                if self._retry_single_upload(shard_path, key):
                    self.logger.info(f"  ✓ {key}")
                    retry_success += 1
                else:
                    self.logger.warning(f"  ✗ {key}")
                    retry_fail += 1
        
        self.logger.info("")
        self.logger.info(f"Retry complete: {retry_success} succeeded, {retry_fail} failed")
        
        # Update stats
        self.stats['uploaded'] += retry_success


# ============================================================================
# CLI
# ============================================================================

def parse_args():
    """Parse command line arguments"""
    parser = argparse.ArgumentParser(
        description="WebDataset → PIL Processing → R2 Upload Pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Basic usage
  python wds_r2_pipeline.py --input /mnt/e621/e621_2024/original

  # Custom parameters
  python wds_r2_pipeline.py --input ./shards --max-edge 1024 --proc-workers 16

  # Dry run (no actual upload)
  python wds_r2_pipeline.py --input ./shards --dry-run

  # Force reprocess all shards
  python wds_r2_pipeline.py --input ./shards --force
        """
    )
    
    # Input options
    parser.add_argument('--input', '-i', type=str, default=None,
                        help='Input directory containing tar shards')
    parser.add_argument('--pattern', '-p', type=str, default='*.tar',
                        help='Glob pattern for tar files (default: *.tar)')
    
    # Processing options
    parser.add_argument('--max-edge', type=int, default=1024,
                        help='Maximum edge size for resize (default: 1024)')
    parser.add_argument('--bg-color', type=str, default='255,255,255',
                        help='Background RGB for alpha compositing (default: 255,255,255)')
    parser.add_argument('--lossless', action='store_true', default=True,
                        help='Use lossless WebP encoding (default: True)')
    parser.add_argument('--lossy', action='store_true',
                        help='Use lossy WebP encoding')
    parser.add_argument('--webp-method', type=int, default=4, choices=range(7),
                        help='WebP compression method 0-6 (default: 4)')
    parser.add_argument('--webp-quality', type=int, default=80,
                        help='WebP quality for lossy mode (default: 80)')
    
    # Parallelism options
    parser.add_argument('--proc-workers', type=int, default=None,
                        help='Number of processing workers (default: CPU/2)')
    parser.add_argument('--upload-workers', type=int, default=192,
                        help='Number of upload workers (default: 192)')
    parser.add_argument('--max-inflight', type=int, default=2048,
                        help='Maximum inflight uploads for backpressure (default: 2048)')
    
    # R2 options
    parser.add_argument('--prefix', type=str, default='',
                        help='R2 key prefix')
    parser.add_argument('--underscore-to-slash', action='store_true',
                        help='Convert underscores to slashes in keys')
    
    # Behavior options
    parser.add_argument('--checkpoint', type=str, default='processed_shards.txt',
                        help='Checkpoint file for resume support')
    parser.add_argument('--force', '-f', action='store_true',
                        help='Force reprocess all shards (ignore checkpoint)')
    parser.add_argument('--dry-run', '-n', action='store_true',
                        help='Dry run (process but do not upload)')
    parser.add_argument('--verbose', '-v', action='store_true',
                        help='Verbose logging')
    
    # Manifest options
    parser.add_argument('--manifest', type=str, default=None,
                        help='Manifest file for tracking uploads (default: auto from input dir)')
    parser.add_argument('--to-parquet', type=str, metavar='JSONL_FILE',
                        help='Convert a JSONL manifest to Parquet format and exit')
    
    return parser.parse_args()


def main():
    args = parse_args()
    
    # Handle parquet conversion mode
    if args.to_parquet:
        print(f"Converting {args.to_parquet} to Parquet...")
        try:
            out_path = ManifestLogger.to_parquet(args.to_parquet)
            print(f"Created: {out_path}")
            
            # Show stats
            import pandas as pd
            df = pd.read_parquet(out_path)
            print(f"Records: {len(df):,}")
            print(f"Uploaded: {df['uploaded'].sum():,}")
            print(f"Resized: {df['resized'].sum():,}")
            print(f"File size: {Path(out_path).stat().st_size / 1024 / 1024:.1f} MB")
        except Exception as e:
            print(f"Conversion failed: {e}")
            sys.exit(1)
        return
    
    # Require --input for pipeline mode
    if not args.input:
        print("Error: --input/-i is required for pipeline mode")
        print("Use --to-parquet for converting manifest to parquet")
        sys.exit(1)
    
    # Parse background color
    try:
        bg_rgb = tuple(int(x) for x in args.bg_color.split(','))
        if len(bg_rgb) != 3:
            raise ValueError
    except ValueError:
        print(f"Invalid bg-color format: {args.bg_color}. Use R,G,B format.")
        sys.exit(1)
    
    # Determine process workers
    proc_workers = args.proc_workers
    if proc_workers is None:
        proc_workers = mp.cpu_count()  # Use all cores
    
    # Auto-generate manifest filename from input directory if not specified
    manifest_file = args.manifest
    if manifest_file is None:
        # Use last 2 path components for unique naming
        input_path = Path(args.input).resolve()
        dir_parts = input_path.parts[-2:] if len(input_path.parts) >= 2 else input_path.parts[-1:]
        dir_name = '_'.join(dir_parts).replace(' ', '_')
        manifest_file = f"upload_manifest_{dir_name}.jsonl"
    
    # Create config
    config = PipelineConfig(
        input_dir=args.input,
        pattern=args.pattern,
        max_edge=args.max_edge,
        bg_rgb=bg_rgb,
        lossless=not args.lossy,
        webp_method=args.webp_method,
        webp_quality=args.webp_quality,
        proc_workers=proc_workers,
        upload_workers=args.upload_workers,
        max_inflight=args.max_inflight,
        checkpoint_file=args.checkpoint,
        manifest_file=manifest_file,
        r2_prefix=args.prefix,
        underscore_to_slash=args.underscore_to_slash,
        force=args.force,
        dry_run=args.dry_run,
        verbose=args.verbose
    )
    
    # Run pipeline
    try:
        pipeline = Pipeline(config)
        pipeline.run()
    except KeyboardInterrupt:
        print("\nInterrupted by user")
        sys.exit(1)
    except Exception as e:
        print(f"Pipeline failed: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
