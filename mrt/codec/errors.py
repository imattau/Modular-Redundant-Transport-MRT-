class MRTError(Exception):
    """Base class for all MRT errors."""


class InsufficientShares(MRTError):
    """Fewer than the minimum required shares were provided."""


class ReconstructionError(MRTError):
    """CRT reconstruction produced an invalid result."""


class BufferOverflow(MRTError):
    """Out-of-order block buffer exceeded its maximum size."""


class NegotiationTimeout(MRTError):
    """Negotiation did not complete before the configured timeout."""


class RetransmitTimeout(MRTError):
    """A retransmission request was not satisfied in time."""

