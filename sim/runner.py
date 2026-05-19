from __future__ import annotations

import math
from collections.abc import Iterator
from dataclasses import dataclass


@dataclass
class SimConfig:
    n: int
    k: int
    data_size: int
    block_size: int


def sweep_configs(
    n_values: list[int],
    k_ratios: list[float],
    data_size: int,
    block_size: int,
) -> Iterator[SimConfig]:
    for n in n_values:
        for k_ratio in k_ratios:
            k = math.ceil(n * k_ratio)
            if k >= n or k < 2:
                continue
            yield SimConfig(n=n, k=k, data_size=data_size, block_size=block_size)

