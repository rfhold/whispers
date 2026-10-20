"""Explicit worker device selection; CUDA never falls back to CPU."""

import re


class CudaUnavailable(RuntimeError):
    pass


def parse_device(value):
    if value == "cpu":
        return value
    if re.fullmatch(r"cuda:(0|[1-9][0-9]*)", value) and int(value[5:]) <= 4294967295:
        return value
    raise ValueError("device must be cpu or cuda:<nonnegative ordinal>")


def select_device(torch, value):
    value = parse_device(value)
    if value != "cpu":
        ordinal = int(value[5:])
        if not torch.cuda.is_available() or ordinal >= torch.cuda.device_count():
            raise CudaUnavailable()
        major, minor = torch.cuda.get_device_capability(ordinal)
        arches = torch._C._cuda_getArchFlags().split()
        if not any(f"sm_{major}{m}" in arches for m in range(minor + 1)):
            raise CudaUnavailable()
        torch.cuda.set_device(ordinal)
    return value
