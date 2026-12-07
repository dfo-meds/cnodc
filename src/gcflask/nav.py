"""Some nice structures for organizing menus"""

import typing as t

import flask
import flask_login
import markupsafe

from gcapp.i18n.base import BaseDString
from gcflask.user import current_user


class BaseNav:
    """Base class for navigation."""

    def __init__(self):
        self.children: dict[str, NavItem] = {}

    def __call__(self) -> markupsafe.Markup:
        return self.__html__()

    def __html__(self):
        return markupsafe.Markup(self.markup())   # nosec: B704  # trusted data only

    def append_at(self, position: list[str], item: NavItem):
        """Appends a child node at the position within this menu."""
        position_this_level = position.pop(0)
        if not position:
            if item.order is None:
                if not self.children:
                    item.order = 0
                else:
                    item.order = max([x.order or 0 for x in self.children.values()]) + 1
            self.children[position_this_level] = item
        else:
            self.children[position_this_level].append_at(position, item)

    def markup(self) -> str:
        """Generates markup"""
        raise NotImplementedError

    def sublist_markup(self) -> str:
        """Generates markup for all the child items"""
        if not self.children:
            return ""
        s = '<ul class="menu">'
        for child in sorted(self.children.values(), key=lambda x: x.order):
            s += child.markup()
        s += "</ul>"
        return s


class NavItem(BaseNav):
    """An item in the menu"""

    def __init__(
        self,
        text: str | BaseDString,
        link: str,
        order: int | None = None,
        require_permissions: t.Sequence[str] | None = None,
    ):
        super().__init__()
        self.text = text
        self.link = link
        self.order = order
        self.permissions = require_permissions

    def check_access(self) -> bool:
        """Checks if we have access to this item."""
        if flask.has_request_context():
            if not self.permissions:
                return True
            return current_user().require_all(self.permissions)
        return False

    def markup(self) -> str:
        """Generates markup, if we have access."""
        s = ""
        if self.check_access():
            s = "<li>"
            s += f'<a href="{markupsafe.escape(flask.url_for(self.link))}">{markupsafe.escape(self.text)}</a>'
            s += self.sublist_markup()
            s += "</li>"
        return s


class NavMenu(BaseNav):
    """Top-level container menu that just generates the items of its children."""

    def markup(self) -> str:
        return self.sublist_markup()
