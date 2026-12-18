
def run():
    import sys
    if len(sys.argv) == 1 or sys.argv[1] == "run":
        from pipeman.service.boot import build_processor
        controller = build_processor()
        controller.start()
    else:
        from pipeman.boot import init_pipeman
        system = init_pipeman("cli", enable_metrics=False)

        from gcclick.clicksystem import ClickApp

        click_app = ClickApp()
        system.init_click_app(click_app)
        click_app()

if __name__ == "__main__":
    run()
