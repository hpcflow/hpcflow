"""Keep each documentation section's sidebar independent of the other sections."""

from typing import TYPE_CHECKING

from bs4 import BeautifulSoup
from furo.navigation import get_navigation_tree  # type: ignore[import-untyped]
from sphinx.errors import ExtensionError

if TYPE_CHECKING:
    from sphinx.application import Sphinx
    from sphinx.environment import BuildEnvironment


def refresh_navigation(app: "Sphinx", env: "BuildEnvironment") -> list[str]:
    """Every HTML sidebar depends on the global toctree, not just its own source.

    Sphinx's incremental dependency tracking does not cover the section tree we
    extract in page_context. Rewrite HTML for all documents so unchanged pages
    cannot retain an earlier ordering or title after a navigation edit.
    """
    if app.builder is not None and app.builder.format == "html":
        return sorted(env.found_docs)
    return []


def page_context(app, pagename, templatename, context, doctree):
    sections = context.get("sections", [])
    if not sections or "toctree" not in context:
        return

    active = next(
        (
            (target, label)
            for target, label in sections
            if pagename.startswith(target.rsplit("/", 1)[0] + "/")
        ),
        None,
    )
    context["active_section"] = active
    if active is None:
        # Home, search and other pages outside a section offer a short site menu.
        context["section_navigation_tree"] = get_navigation_tree(
            context["toctree"](
                collapse=False,
                titles_only=True,
                maxdepth=1,
                includehidden=True,
            )
        )
        return

    target, label = active
    soup = BeautifulSoup(
        context["toctree"](
            collapse=False,
            titles_only=True,
            maxdepth=-1,
            includehidden=True,
        ),
        "html.parser",
    )
    overview_url = context["pathto"](target)
    overview = soup.find("a", href=overview_url)
    if overview is None:
        raise ExtensionError(f"Navigation section {target!r} is missing from the toctree")

    children = overview.parent.find("ul", recursive=False)
    if children is not None:
        # Promote the selected section's children to the sidebar's top level.
        for item in children.find_all("li"):
            item["class"] = [
                f"toctree-l{int(css[9:]) - 1}" if css.startswith("toctree-l") else css
                for css in item.get("class", [])
            ]
    navigation = get_navigation_tree(str(children) if children else "")
    permanent_groups = {
        "user-guide/index": ("user-guide/features/index",),
        "install/index": (
            "install/configuration/index",
            "install/environments/index",
        ),
    }.get(target, ())
    if permanent_groups:
        navigation_tree = BeautifulSoup(navigation, "html.parser")
        for docname in permanent_groups:
            link = navigation_tree.find("a", href=context["pathto"](docname))
            if link is None or (group := link.parent) is None:
                continue
            # Remove the toggle without changing Furo's current-page styling.
            for toggle in group.find_all(["input", "label"], recursive=False):
                toggle.decompose()
            group["class"] = [
                css for css in group.get("class", []) if css != "has-children"
            ]
        navigation = str(navigation_tree)
    context["section_navigation_tree"] = navigation
    context["section_overview_current"] = pagename == target


def setup(app):
    app.connect("env-updated", refresh_navigation)
    app.connect("html-page-context", page_context)
    return {"parallel_read_safe": True, "parallel_write_safe": True}
