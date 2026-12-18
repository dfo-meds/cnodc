from autoinject import injector

from medsutil.ocproc2 import QCResult
from medsutil.ocproc2.refs import ParentRecordRef
from nodb.interface import NODB
from pipeman.programs.qc.base import DeepDiveChecker


class GTSPPMandatoryManualReviewCheck(DeepDiveChecker):
    nodb: NODB = None

    @injector.construct
    def __init__(self):
        super().__init__(
            test_protocol="gtspp",
            test_name="mandatory_review",
            test_version="1.0",
            test_tags=["GTSPP_5.1"],
        )

    def parent_record_check(self, ref: ParentRecordRef):
        nodb_platform = self.get_current_platform(True)
        if nodb_platform is not None and nodb_platform.mandatory_review:
            self.update_qc_result(QCResult.MANUAL_REVIEW)
            self.add_qc_message("review_required", "", None, "mandatory_review")
