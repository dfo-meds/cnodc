import medsutil.ocproc_math as omath
from medsutil.ocproc2.refs import ChildRecordRef, RecordSetRef
from medsutil.ocproc2.util import RequiredQuality
from pipeman.programs.qc.base import ProfileChecker


class GTSPPDensityInversionCheck(ProfileChecker):
    def __init__(self):
        super().__init__(
            test_protocol="gtspp",
            test_name="density_inversion_check",
            test_verison="1.0",
            test_tags=["GTSPP_2.10"],
        )

    def profile_check(self, profile: list[ChildRecordRef], recordset_ref: RecordSetRef):
        if len(profile) < 2:
            return
        self.profile_memory["last"] = {}
        super().profile_check(profile, recordset_ref)

    def level_check(self, record: ChildRecordRef):
        temp_ref = record.parameter_ref("Temperature")
        salinity_ref = record.parameter_ref("PracticalSalinity")
        if temp_ref is None or salinity_ref is None:
            return
        for temp_sref in temp_ref.single_element_refs():
            t_sensor_rank = temp_sref.element.metadata.best(
                "SensorRank", coerce=int, default=0
            )
            for psal_sref in salinity_ref.single_element_refs():
                p_sensor_rank = temp_sref.element.metadata.best(
                    "SensorRank", coerce=int, default=0
                )
                key = (t_sensor_rank, p_sensor_rank)
                with self.review_all(
                    "density_inversion", [temp_sref, psal_sref]
                ) as ctx:
                    self.require_quality(
                        temp_sref.element, RequiredQuality.GOOD_VALUE_WITH_UNITS
                    )
                    self.require_quality(
                        psal_sref.element, RequiredQuality.GOOD_VALUE_WITH_UNITS
                    )
                    density = omath.get_density(
                        temp_sref.element,
                        psal_sref.element,
                        self.current_pressure,
                        self.current_depth,
                        self.current_latitude,
                        self.current_time,
                    )
                    if density is None:
                        self.skip_review("no_density")
                    elif key not in self.profile_memory["last"]:
                        self.profile_memory["last"][key] = density
                        self.skip_review("first_level")
                    else:
                        ctx.check_review_already_complete()
                        self.assert_greater_or_close(
                            density,
                            self.profile_memory["last"][key],
                            msg="density_inversion_detected",
                        )
