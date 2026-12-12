# s3_utils.py
"""
Part 2: S3 & File Discovery (15 pts)

- Path helpers: is_s3_path, get_storage_options, get_filesystem
- Discovery: discover_parquet_files(input_path) — recursive, local or S3, sorted .parquet list
"""

from __future__ import annotations
import os
import glob
import logging
from typing import List, Dict, Any, Optional

logger = logging.getLogger(__name__)


def is_s3_path(path: str) -> bool:
    """
    Check if a path is an S3 path.
    
    Args:
        path: File or directory path
        
    Returns:
        True if path starts with 's3://', False otherwise
    """
    return path.startswith("s3://")


def get_storage_options(path: str, anon: bool = True) -> Dict[str, Any]:
    """
    Get storage options for reading files with pandas/pyarrow.
    
    Args:
        path: File or directory path
        anon: Use anonymous access for S3 (default True for public buckets)
        
    Returns:
        Dictionary of storage options (empty for local, {'anon': True} for S3)
    """
    if is_s3_path(path):
        return {"anon": anon}
    return {}


def get_filesystem(path: str, anon: bool = True):
    """
    Get appropriate filesystem for the given path.
    
    Args:
        path: File or directory path
        anon: Use anonymous access for S3 (default True for public buckets)
        
    Returns:
        s3fs.S3FileSystem for S3 paths, None for local paths
    """
    if is_s3_path(path):
        import s3fs
        return s3fs.S3FileSystem(anon=anon)
    return None  # Local filesystem (use standard os/glob)


def discover_parquet_files(input_path: str, anon: bool = True) -> List[str]:
    """
    Discover all parquet files in a directory (recursive).
    Works with both local paths and S3 paths.
    
    Args:
        input_path: Local directory or S3 path (e.g., 's3://bucket/prefix/')
        anon: Use anonymous S3 access (default True)
        
    Returns:
        Sorted list of parquet file paths
    """
    if is_s3_path(input_path):
        return _discover_s3_parquet_files(input_path, anon)
    else:
        return _discover_local_parquet_files(input_path)


def _discover_local_parquet_files(input_path: str) -> List[str]:
    """
    Discover parquet files in a local directory.
    """
    pattern = os.path.join(input_path, "**", "*.parquet")
    files = glob.glob(pattern, recursive=True)
    
    if not files:
        # Try without recursive
        pattern = os.path.join(input_path, "*.parquet")
        files = glob.glob(pattern)
    
    logger.info(f"Found {len(files)} local parquet files in {input_path}")
    return sorted(files)


def _discover_s3_parquet_files(input_path: str, anon: bool = True) -> List[str]:
    """
    Discover parquet files in an S3 path.
    """
    import s3fs
    
    fs = s3fs.S3FileSystem(anon=anon)
    
    # Remove 's3://' prefix for s3fs
    s3_path = input_path.replace("s3://", "")
    
    # Remove trailing slash if present
    s3_path = s3_path.rstrip("/")
    
    # Find all parquet files
    try:
        files = fs.glob(f"{s3_path}/**/*.parquet")
        
        if not files:
            # Try without recursive pattern
            files = fs.glob(f"{s3_path}/*.parquet")
        
        # Add 's3://' prefix back
        files = [f"s3://{f}" for f in files]
        
        logger.info(f"Found {len(files)} S3 parquet files in {input_path}")
        return sorted(files)
    
    except Exception as e:
        logger.error(f"Error discovering S3 files: {e}")
        raise


# Optional: Helper to read a parquet file (works with both local and S3)
def read_parquet(file_path: str, anon: bool = True):
    """
    Read a parquet file from local or S3.
    
    Args:
        file_path: Local path or S3 path
        anon: Use anonymous S3 access
        
    Returns:
        pandas DataFrame
    """
    import pandas as pd
    
    storage_options = get_storage_options(file_path, anon=anon)
    return pd.read_parquet(file_path, storage_options=storage_options)