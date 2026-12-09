import pathlib
import typing as t

from autoinject import injector

from medsutil.awaretime import AwareDateTime
from medsutil.exceptions import CodedError
from medsutil.ocproc2 import ParentRecord
from medsutil.ocproc2.codecs.ocproc import MEDSASCIICodec
from medsutil.storage import StorageController, FilePath
from nodb.interface import NODBInstance
from nodb.products import ProductDefinition
from pipeman.processing.payloads import FileUploadPayload
from pipeman.processing.scheduled_task import ScheduledTask


class NOAAOutputBuildWorker(ScheduledTask):
    storage: StorageController = None

    @injector.construct
    def __init__(self, **kwargs):
        super().__init__(
            process_name="gtpss_noaa_output", process_version="1.0", **kwargs
        )
        self.set_defaults(
            {
                "product_name": "gtspp_noaa",
                "noaa_temp_directory": None,
                "file_send_queue": "file_sender",
                "noaa_directory": None,
            }
        )

    def load_product(self, db) -> ProductDefinition:
        prod = ProductDefinition.find_by_name(db, self.get_config("product_name"))
        if prod is not None:
            return prod
        raise ValueError(f"missing product [{self.get_config('product_name')}]")

    def execute(self):
        noaa_directory = self.get_config("noaa_directory", None)
        if not noaa_directory:
            raise CodedError("Invalid noaa_directory", 1000, code_space="NOAA-OUTPUT-GTSPP")
        with self.get_handle(self.get_config("noaa_temp_directory", None), True) as handle:
            handle.mkdir(parents=True)
            if not (handle.exists() and handle.is_dir()):
                raise ValueError("Invalid directory handle")
            with self.nodb as db:
                product = self.load_product(db)
                observations = [x for x in product.observations(db, True, limit=999999)]
                if observations:
                    next_file_name = (
                        f"gtpss_{AwareDateTime.now().strftime('%Y%m%d%H%M')}.meds"
                    )
                    def _iterator() -> t.Iterable[ParentRecord]:
                        for prod_obs in observations:
                            obs_data = prod_obs.load_observation_data(db)
                            if obs_data is not None:
                                prod_obs.processed = 1
                                yield obs_data.record

                    temp_dir = self.temp_dir()
                    temp_file = temp_dir / "noaa_output.meds"
                    codec = MEDSASCIICodec(halt_flag=self._halt_flag)
                    codec.dump(temp_file, _iterator())
                    self.breakpoint()
                    temp_file = self.send_via_file_queue(db, temp_file, handle, noaa_directory, next_file_name)
                    try:
                        for obs in observations:
                            if obs.modified_values:
                                db.update_object(obs)
                        db.commit()
                        temp_file = None
                    except Exception:
                        if temp_file and temp_file.exists():
                            temp_file.remove()
                        raise
