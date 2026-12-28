"""Convert Kubernetes memory quantities ("128Mi", "1G") to bytes and back."""
import math

from kubernetes.utils import parse_quantity

MI = 2**20


def to_bytes(quantity: str) -> int:
    return int(parse_quantity(str(quantity)))


def to_mi(num_bytes: int) -> str:
    """Round up to whole MiB, the unit the operator writes back."""
    return f"{math.ceil(num_bytes / MI)}Mi"
