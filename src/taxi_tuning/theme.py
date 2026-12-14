"""Design tokens for the HTML benchmark report. Every colour in the report comes from here.

Palette: ice blue (main, about 60%: page and cards), ocean (secondary, about 30%:
header, text, ordinary bars), aqua green (accent, about 10%: the fastest variant and
the headline speed-ups only).
"""

from __future__ import annotations

ICE_50 = "#F3F9FD"
ICE_100 = "#E6F2FA"
ICE_200 = "#CFE5F4"
ICE_300 = "#A8CFEA"

OCEAN_950 = "#06233D"
OCEAN_900 = "#0B2F52"
OCEAN_700 = "#1F5F96"
OCEAN_MUTED = "#4C6782"
OCEAN_SOFT = "#7C93A8"

AQUA = "#14C79C"
AQUA_DEEP = "#0B8F70"  # accent dark enough for text on ice backgrounds

FONT_DISPLAY = "'Space Grotesk', 'Inter', system-ui, -apple-system, 'Segoe UI', sans-serif"
FONT_BODY = "'Inter', system-ui, -apple-system, 'Segoe UI', sans-serif"

CSS_VARIABLES: dict[str, str] = {
    "--ice-50": ICE_50,
    "--ice-100": ICE_100,
    "--ice-200": ICE_200,
    "--ice-300": ICE_300,
    "--ocean-950": OCEAN_950,
    "--ocean-900": OCEAN_900,
    "--ocean-700": OCEAN_700,
    "--ocean-muted": OCEAN_MUTED,
    "--ocean-soft": OCEAN_SOFT,
    "--aqua": AQUA,
    "--aqua-deep": AQUA_DEEP,
    "--font-display": FONT_DISPLAY,
    "--font-body": FONT_BODY,
    # Bar roles: the baseline recedes, the fastest variant gets the accent.
    "--bar-baseline": OCEAN_SOFT,
    "--bar-variant": OCEAN_700,
    "--bar-best": AQUA,
}


def css_root() -> str:
    """The tokens as a CSS :root block, injected at the top of the report's stylesheet."""
    lines = [f"  {name}: {value};" for name, value in CSS_VARIABLES.items()]
    return ":root {\n" + "\n".join(lines) + "\n}"
