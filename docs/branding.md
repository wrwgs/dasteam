# DasTeam — Logo and visual identity

The canonical logo for dasteam is the following Unicode wordmark:

𝓓𝓪𝓼𝗧𝗲𝗮𝗺

## Design rationale
Inspired by the typography of Mein Schiff, the logo combines handwritten German Das with printed Team. The contrast conveys the human and technical aspects of orchestrating a team of AI agents.

The logo consists entirely of seven Unicode characters, allowing the same visual identity to appear in graphical and terminal environments.

## Design rules
- Das — Mathematical Bold Script.
- Team — Mathematical Sans-Serif Bold.
- Capital D and T, no intervening whitespace.
- Single foreground color, inherited from the active theme.
- No underline, gradients, icons, borders, or additional decoration.
- Preserve the original Unicode glyphs and their natural proportions.

## Implementation
### GitHub README
<h1 align="center">𝓓𝓪𝓼𝗧𝗲𝗮𝗺</h1>

### Terminal
Use the literal Unicode string in the TUI header, startup screen, and other appropriate branding locations. Inherit the terminal foreground color. Provide DasTeam as a fallback.

### Web UI
Render the Unicode wordmark at an appropriate enlarged font size, inheriting the current text color. Consider bundling a compatible mathematical font for consistent rendering.

### Graphical assets
Where an image is required, derive an SVG from the actual Unicode glyph outlines using a suitable reference font. Preserve transparency and support both light and dark backgrounds.

## Naming convention
| Context | Name |
|---|---|
| Visual branding | 𝓓𝓪𝓼𝗧𝗲𝗮𝗺 |
| Prose and documentation | DasTeam |
| CLI, repository, package, configuration | dasteam |

The Unicode styling is exclusively for visual branding. Keep identifiers, searchable text, and accessibility labels in ordinary characters.
