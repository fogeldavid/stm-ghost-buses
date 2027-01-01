"""Builds the dashboard file from the SQL files next to it: python databricks/dashboard/build.py

Databricks keeps queries and layout in one JSON file, which is hard to read and review.
Edit the SQL or this layout instead, then run this and `databricks bundle deploy`.
"""

import json
from pathlib import Path

FOLDER = Path(__file__).parent
OUTPUT = FOLDER / "pipeline_health.lvdash.json"
BLUE, GOOD, BAD = "#257de0", "#008a17", "#d03b3b"

INTRO = [
    "**Is the pipeline collecting, matching and labelling as it should? "
    "Days are in Eastern Time (ET), and only finished days are shown.**",
]
TABLE_NOTE = "Red numbers are outside their limit"
TABLE_COLUMNS = {  # title, number format and what turns it red: column, comparison, value
    "day": ("Day", None, None),
    "scheduled": ("Scheduled trips", "0,0", None),
    "ran": ("Ran", "0,0", None),
    "ghost": ("Ghost", "0,0", None),
    "cancelled": ("Cancelled", "0,0", None),
    "unknown": ("Unknown", "0,0", None),
    "ghost_pct": ("Ghost rate (%)", "0.00", ("ghost_level", "=", "High")),
    "match_pct": ("Match rate (%)", "0.00", ("match_pct", "<", "99")),
    "files_pct": ("Files collected (%)", "0.00", ("files_pct", "<", "95")),
    "minutes_down": ("Downtime (min)", "0,0", ("minutes_down", ">", "72")),
}
THEME = {
    "canvasBackgroundColor": {"light": "#E9EDF3", "dark": "#11161D"},
    "widgetBackgroundColor": {"light": "#FFFFFF", "dark": "#1B222C"},
    "widgetBorderColor": {"light": "#FFFFFF", "dark": "#1B222C"},
    "fontColor": {"light": "#1A2433", "dark": "#EEF0F2"},
    "selectionColor": {"light": BLUE, "dark": "#6aabf1"},
    "visualizationColors": [BLUE, "#f47230", "#00b894", "#6a4ce2", "#f2a600"],
    "widgetHeaderAlignment": "LEFT",
    "widgetPadding": 16,
    "widgetCornerRadius": 12,
    "widgetShadow": 30,
}


def widget(name, dataset, fields, spec, title, description=None):
    frame = {"showTitle": True, "title": title}
    if description:
        frame |= {"showDescription": True, "description": description}
    query = {
        "datasetName": dataset,
        "fields": [{"name": field, "expression": f"`{field}`"} for field in fields],
        "disaggregated": True,
    }
    return {
        "name": name,
        "queries": [{"name": "main_query", "query": query}],
        "spec": spec | {"frame": frame},
    }


PERCENT = {"type": "number-percent", "decimalPlaces": {"type": "max", "places": 1}}


def text_tile(field, title, description, size):
    """A tile without a limit, so it is never red or green."""
    style = {"bold": True, "fontSize": size}
    value = {"fieldName": field, "displayName": title, "style": style}
    spec = {"version": 2, "widgetType": "counter", "encodings": {"value": value}}
    return widget(field, "status", [field], spec, title, description)


def tile(field, limit, title, description, limit_text, number_format=None):
    """A number with its limit underneath: green inside the limit, red outside.

    `limit` is a column too, so the tile can show it. {} in `limit_text` stands
    for the limit. Text that starts with Minimum means higher is better.
    """
    good, bad = (">=", "<") if limit_text.startswith("Minimum") else ("<=", ">")
    rules = [
        {"condition": {"operator": operator}, "color": color}  # compares with the target
        for operator, color in ((good, GOOD), (bad, BAD))
    ]
    value = {
        "fieldName": field,
        "displayName": title,
        "style": {"bold": True, "fontSize": 26, "rules": rules},
    }
    target = {
        "fieldName": limit,
        "displayName": "Limit",
        "formatTemplate": limit_text.replace("{}", "{{ @formatted }}"),
    }
    if limit_text.endswith(" min"):
        value["formatTemplate"] = "{{ @formatted }} min"
    if number_format:
        value["format"] = target["format"] = number_format
    encodings = {"value": value, "target": target}
    spec = {"version": 2, "widgetType": "counter", "encodings": encodings}
    return widget(field, "status", [field, limit], spec, title, description)


def bars(dataset, y, y_title, series, colors, layout, title, description):
    mappings = [{"value": value, "color": color} for value, color in colors.items()]
    encodings = {
        "x": {
            "fieldName": "day",
            "scale": {"type": "temporal"},
            "axis": {"hideTitle": True},
            "displayName": "Day",
        },
        "y": {
            "fieldName": y,
            "scale": {"type": "quantitative"},
            "format": PERCENT,
            "displayName": y_title,
        },
        "label": {"show": False, "showTotal": True},  # above the bar, not inside it
        "color": {
            "fieldName": series,
            "scale": {"type": "categorical", "mappings": mappings},
            "legend": {"position": "bottom", "hideTitle": True},
            "displayName": series.replace("_", " ").capitalize(),
        },
    }
    spec = {"version": 3, "widgetType": "bar", "encodings": encodings, "mark": {"layout": layout}}
    return widget(dataset, dataset, ["day", y, series], spec, title, description)


def column(order, name, title, number_format, red_when):
    """The older table format, because the newer one can't align numbers with headings."""
    kind = {"type": "date", "displayAs": "datetime", "dateTimeFormat": "ddd, MMM D"}
    if number_format:
        kind = {"type": "float", "displayAs": "number", "numberFormat": number_format}
    if red_when:
        field, comparison, value = red_when
        rule = {
            "if": {"column": field, "fn": comparison, "literal": value},
            "value": {"foregroundColor": BAD},
        }
        kind["cellFormat"] = {"default": {"foregroundColor": None}, "rules": [rule]}
    return kind | {
        "fieldName": name,
        "displayName": title,
        "title": title,
        "order": order,
        "visible": True,
        "alignContent": "left",  # headings are always on the left, so numbers match them
        "booleanValues": ["false", "true"],
        "allowSearch": False,
        "allowHTML": False,
        "highlightLinks": False,
        "useMonospaceFont": False,
        "preserveWhitespace": False,
    }


def build():
    columns = [
        column(order, name, *settings)
        for order, (name, settings) in enumerate(TABLE_COLUMNS.items())
    ]
    table = {
        "version": 1,
        "widgetType": "table",
        "encodings": {"columns": columns},
        "invisibleColumns": [],
        "allowHTMLByDefault": False,
        "itemsPerPage": 25,
        "paginationSize": "default",
        "condensed": True,
        "withRowNumber": False,
    }
    placed = [  # widget, then x, y, width and height on a grid 6 wide
        ({"name": "intro", "multilineTextboxSpec": {"lines": INTRO}}, 0, 0, 6, 1),
        (text_tile("day_shown", "Day shown", "Last full day collected", 26), 0, 1, 1, 3),
        (
            tile("files_share", "files_limit", "Files collected",
                 "Share of expected files", "Minimum {}", PERCENT),
            1, 1, 1, 3,
        ),
        (
            tile("minutes_down", "downtime_limit", "Feed downtime",
                 "Time without live data", "Maximum {} min"),
            2, 1, 1, 3,
        ),
        (
            tile("match_share", "match_limit", "Match rate",
                 "Live trips in the schedule", "Minimum {}", PERCENT),
            3, 1, 1, 3,
        ),
        (
            tile("ghost_share", "ghost_limit", "Ghost rate",
                 "Trips with no bus seen", "Normal is under {}", PERCENT),
            4, 1, 1, 3,
        ),
        (text_tile("last_file", "Last file (ET)", "Newest file collected", 17), 5, 1, 1, 3),
        (
            bars(
                "ghost_rate",
                "ghost_share",
                "Share of trips",
                "level",
                {"Usual": BLUE, "High": BAD},
                "stack",
                "Ghost rate by day, last 30 days",
                "Share of scheduled trips where no bus was seen. Red days are more than 1.5 times "
                "the average of the previous 14 days.",
            ),
            0, 4, 6, 7,
        ),
        (
            widget("daily", "daily_health", [*TABLE_COLUMNS, "ghost_level"], table, "Day by day",
                   TABLE_NOTE),
            0, 11, 6, 8,
        ),
    ]  # fmt: skip
    layout = [
        {"widget": item, "position": {"x": x, "y": y, "width": width, "height": height}}
        for item, x, y, width, height in placed
    ]
    datasets = [
        {
            "name": path.stem,
            "displayName": path.stem.replace("_", " ").capitalize(),
            "queryLines": path.read_text().splitlines(keepends=True),
        }
        for path in sorted(FOLDER.glob("*.sql"))
    ]
    page = {"name": "health", "displayName": "Pipeline health", "pageType": "PAGE_TYPE_CANVAS"}
    dashboard = {
        "datasets": datasets,
        "pages": [page | {"layout": layout}],
        "uiSettings": {"theme": THEME},
    }
    return json.dumps(dashboard, indent=2) + "\n"


if __name__ == "__main__":
    OUTPUT.write_text(build())
    print(f"Wrote {OUTPUT.name}")
