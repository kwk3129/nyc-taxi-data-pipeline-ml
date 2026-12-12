"""
Part 3: Partition Optimization (20 pts) — `partition_optimization.py`

- **`parse_size(size_str)`**: Parse `"200MB"`, `"1.5GB"`, etc. → bytes.
- **`find_optimal_partition_size(...)`**: 
        Test candidate sizes (e.g. 50MB–1GB), 
        use PyArrow batching, measure time/memory; 
        pick best within `max_memory_usage`. Support S3."""


from __future__ import annotations
import re
from typing import Union
import time
import logging
from typing import Iterable, List, Dict, Any, Callable



def parse_size(size_str: Union[str, int, float]) -> int:

    """
    Parse human-readable size strings into bytes.
    Args:
        size_str: Size specification.Can be a string with units or a numeric value interpreted as bytes.
    Returns:
        Size in bytes.
    Raises:
        ValueError: If the format of the size string is invalid.
    """

    if isinstance(size_str, (int, float)):
        return int(size_str)
    matches = re.fullmatch(r"([\d.]+)\s*(kb|mb|gb|b)?", size_str.strip().lower())

    if not matches:
        raise ValueError(f"invalid size string: {size_str}")
    
    value = float(matches.group(1))
    unit = matches.group(2) or "b"
    factor = {"b": 1,"kb": 1024,"mb": 1024 ** 2,"gb": 1024 ** 3}[unit]
    result= int(value*factor)

    return result




logger = logging.getLogger(__name__)


def find_optimal_partition_size(
    files: List[str],
    candidate: Iterable[str],
    read_fn: Callable[[str, int], int],
    max_memory: int = 64000
) -> Dict[str, Any]:
    
    """
    Try different partition sizes and select the best one based on runtime.
    Args:
        files: List of parquet file paths.
        candidate: Partition sizes to test.
        read_fn: This function reads a file with a given partition siz and returns number of rows read.
        max_memory: Upper bound on memory usage(best-effort).
    Returns:
        Dictionary with chosen partition size and relative performance stats.
    """

    results = []

    for size in candidate:
        part_bytes = parse_size(size)
        logger.info("Testing partition size=%s", size)

        start = time.time()
        
        try:
            rows = sum(read_fn(f, part_bytes) for f in files)
            elapsed = time.time() - start
            results.append({
                "partition_size": size,
                "runtime_sec": elapsed,
                "rows": rows
            })

        except MemoryError:
            logger.warning("Partition size of OOM is %s", size)
            continue
        except Exception as e:
            logger.warning("Error: partition size is %s: %s", size, e)
            continue

    if not results:
        raise RuntimeError("Not valid")

    best = min(results, key=lambda x: x["runtime_sec"])
    logger.info("Chosen partition size is %s", best["partition_size"])

    return best