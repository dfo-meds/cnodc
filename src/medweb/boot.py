import typing as t

if t.TYPE_CHECKING:
    from medweb.system import MedWebSystem


def boot_medweb(app_type: str, default_config: dict | None = None) -> MedWebSystem:
    from gcapp.boot import boot_system

    system: MedWebSystem = boot_system(
        app_name="medweb",
        app_components=[app_type],
        system_cls="medweb.system.MedWebSystem",
        enable_metrics=True,
        is_multiprocessing=True,
        init_hooks=[_init_system],
        manual_overrides={
            "nodb.interface.NODB": "nodb.controller.NODBPostgresController",
            "gcflask.auth.SessionStore": "medweb.nodb_sessions.NODBSessionStore",
            "gcapp.i18n.base.TranslationManager": "gcapp.i18n.filetm.TomlTranslationManager",
            "gcapp.i18n.base.LanguageDetector": "gcflask.langdetect.HttpLanguageDetector",
        },
        default_config=default_config or {},
    )
    return system


def _init_system(s: MedWebSystem):
    s.plugins.discover_from_package("medweb.apps")
    s.plugins.add_plugin("nodb")
