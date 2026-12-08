import os
import typing as t

import yaml

from nodb.interface import NODB

from autoinject import injector, auto
from gcclick.clicksystem import ClickSystemMixin
from gcflask.flasksystem import FlaskSystemMixin


class MedWebSystem(ClickSystemMixin, FlaskSystemMixin):

    def __init__(self):
        super().__init__()
        self._role_files: set[os.PathLike] = set()
        self.on_setup_data(self._load_roles)

    def add_roles(self, role_yaml_file: os.PathLike):
        self._role_files.add(role_yaml_file)

    @injector.inject
    def _load_roles(self, nodb: NODB = auto()):
        with nodb as db:
            for role_file in self._role_files:
                with open(role_file) as handle:
                    data = yaml.safe_load(handle) or {}
                    for role_name, permissions in data.items():
                        for permission in permissions:
                            db.grant_permission(role_name, permission)
            db.commit()
