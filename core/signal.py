"""
signal.py — typed Signal object and composite scoring.

v5: No logic changes. expiry field added to serialisation.
WEIGHTS is a module-level constant — NOT a class attribute.
"""
from __future__ import annotations
from dataclasses import dataclass, field
from datetime import datetime
from typing import List, Optional

SIGNAL_WEIGHTS = {
    "oi":       0.25,
    "vix":      0.20,
    "greeks":   0.20,
    "breadth":  0.15,
    "volume":   0.10,
    "momentum": 0.10,
}

STRATEGY_SIGNAL_WEIGHTS = {
    "ORB": {
        "oi": 0.15, "vix": 0.10, "greeks": 0.10,
        "breadth": 0.05, "volume": 0.30, "momentum": 0.30,
    },
    "VWAP": {
        "oi": 0.15, "vix": 0.15, "greeks": 0.25,
        "breadth": 0.25, "volume": 0.10, "momentum": 0.10,
    },
    "MEAN_REV": {
        "oi": 0.15, "vix": 0.30, "greeks": 0.10,
        "breadth": 0.30, "volume": 0.05, "momentum": 0.10,
    },
    "SQUEEZE": {
        "oi": 0.15, "vix": 0.10, "greeks": 0.10,
        "breadth": 0.05, "volume": 0.40, "momentum": 0.20,
    },
    "EMA": {
        "oi": 0.20, "vix": 0.15, "greeks": 0.15,
        "breadth": 0.10, "volume": 0.25, "momentum": 0.15,
    },
}


@dataclass
class Signal:
    strategy_id:      str
    instrument:       str
    direction:        str
    regime_required:  List[str]
    side:             str = "BUY"

    entry_premium:  float = 0.0
    sl_premium:     float = 0.0
    t1_premium:     float = 0.0
    t2_premium:     float = 0.0

    sl_distance_index: Optional[float] = None

    strike:      float        = 0.0
    delta:       float        = 0.5
    expiry:      Optional[str] = None
    security_id: str          = ""
    signal_id:   str          = field(default_factory=lambda: __import__("uuid").uuid4().hex[:8])

    score_oi:       float = 0.0
    score_vix:      float = 0.0
    score_greeks:   float = 0.0
    score_breadth:  float = 0.0
    score_volume:   float = 0.0
    score_momentum: float = 0.0

    confidence: float    = field(init=False, default=0.0)
    timestamp:  datetime = field(default_factory=datetime.now)
    notes:      str      = ""

    lot_size:   int = 0
    final_lots: int = 0

    def __post_init__(self) -> None:
        self._compute_confidence()

    def _compute_confidence(self) -> None:
        w = STRATEGY_SIGNAL_WEIGHTS.get(self.strategy_id, SIGNAL_WEIGHTS)
        self.confidence = round(
            w.get("oi", 0)       * self.score_oi
            + w.get("vix", 0)      * self.score_vix
            + w.get("greeks", 0)   * self.score_greeks
            + w.get("breadth", 0)  * self.score_breadth
            + w.get("volume", 0)   * self.score_volume
            + w.get("momentum", 0) * self.score_momentum,
            4,
        )

    def recompute(self) -> None:
        self._compute_confidence()

    def to_dict(self) -> dict:
        return {
            "strategy_id":       self.strategy_id,
            "instrument":        self.instrument,
            "direction":         self.direction,
            "side":              self.side,
            "strike":            self.strike,
            "expiry":            self.expiry,
            "entry_premium":     self.entry_premium,
            "sl_premium":        self.sl_premium,
            "t1_premium":        self.t1_premium,
            "t2_premium":        self.t2_premium,
            "delta":             self.delta,
            "sl_distance_index": self.sl_distance_index,
            "confidence":        self.confidence,
            "regime_required":   self.regime_required,
            "timestamp":         self.timestamp.isoformat(),
            "notes":             self.notes,
            "security_id":       self.security_id,
            "signal_id":         self.signal_id,
            "lot_size":          self.lot_size,
            "final_lots":        self.final_lots,
        }

    @staticmethod
    def from_dict(data: dict) -> "Signal":
        sig = Signal(
            strategy_id      = data["strategy_id"],
            instrument       = data["instrument"],
            direction        = data["direction"],
            regime_required  = data["regime_required"],
            side             = data.get("side", "BUY"),
            entry_premium    = data["entry_premium"],
            sl_premium       = data["sl_premium"],
            t1_premium       = data["t1_premium"],
            t2_premium       = data["t2_premium"],
            delta            = data.get("delta", 0.5),
            sl_distance_index= data.get("sl_distance_index"),
            strike           = data["strike"],
            expiry           = data.get("expiry"),
            notes            = data.get("notes", ""),
            security_id      = data.get("security_id", ""),
        )
        sig.confidence = data.get("confidence", 0.0)
        sig.lot_size   = data.get("lot_size", 0)
        sig.final_lots = data.get("final_lots", 0)
        sig.signal_id  = data.get("signal_id", __import__("uuid").uuid4().hex[:8])
        if "timestamp" in data:
            sig.timestamp = datetime.fromisoformat(data["timestamp"])
        return sig
