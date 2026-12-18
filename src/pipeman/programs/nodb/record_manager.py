import datetime
import enum
import functools
import logging
import typing as t
import uuid
from collections import defaultdict

from autoinject import injector

from medsutil import ocproc2
from medsutil.awaretime import AwareDateTime
from medsutil.ocproc2 import OCProc2Ontology, SingleElement
from medsutil.ocproc2.util import Quality
from medsutil.units import UnitConverter
from nodb.interface import LockType, NODBInstance
from nodb.observations import (
    DataMode,
    NODBMission,
    NODBObservation,
    NODBObservationData,
    NODBObservationRelationship,
    NODBPlatform,
    NODBSourceFile,
    NODBWorkingRecord,
    ObservationRelationshipType, SourceFileStatus,
)
from pipeman.programs.nodb.dedupe import RelationshipAction


class CreationResultType(enum.Enum):
    NEW = "N"
    UPDATE = "U"
    DUPLICATE = "D"
    COPY_EXISTS = "C"
    MERGE = "M"


class NODBCreationResult:
    def __init__(
        self,
        obs_uuid: str,
        received_date: datetime.date,
        dupe_action: CreationResultType,
        other_items: dict[RelationshipAction, set[tuple[str, datetime.date]]] | None = None,
    ):
        self.obs_uuid = obs_uuid
        self.received_date = received_date
        self.action = dupe_action
        self.merge_with = set()
        rels = other_items or {}
        if RelationshipAction.MERGE in other_items:
            self.merge_with.update(rels[RelationshipAction.MERGE])
        self.relationships = {
            k: v for k, v in rels.items() if k is not RelationshipAction.MERGE
        }


class NODBRecordManager:
    converter: UnitConverter = None
    ontology: OCProc2Ontology = None

    @injector.construct
    def __init__(self, db: NODBInstance):
        self._log = logging.getLogger("cnodc.nodb.record_manager")
        self._db = db
        self._prep_obs_data = NODBObservationData.prepare_insert(
            self._db, name="rm_insert_obs_data"
        )
        self._prep_obs = NODBObservation.prepare_insert(self._db, name="rm_insert_obs")
        self._memory = {}

    def __enter__(self):
        self._prep_obs.__enter__()
        self._prep_obs_data.__enter__()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._prep_obs_data.__exit__(exc_type, exc_val, exc_tb)
        self._prep_obs.__exit__(exc_type, exc_val, exc_tb)
        self._memory = {}

    def create_completed_entry_from_source_file(
        self,
        record: ocproc2.ParentRecord,
        message_idx: int,
        record_idx: int,
        source_file: NODBSourceFile,
    ) -> NODBCreationResult:
        return self.create_completed_entry(
            record=record,
            message_idx=message_idx,
            record_idx=record_idx,
            source_file_uuid=source_file.source_uuid,
            received_date=source_file.received_date,
        )

    def create_completed_entry_from_working_record(
        self, working: NODBWorkingRecord
    ) -> NODBCreationResult:
        return self.create_completed_entry(
            record=t.cast(ocproc2.ParentRecord, working.record),
            message_idx=t.cast(int, working.message_idx),
            record_idx=t.cast(int, working.record_idx),
            source_file_uuid=t.cast(str, working.source_file_uuid),
            received_date=t.cast(datetime.date, working.received_date),
            original_uuid=working.working_uuid,
        )

    def _check_completed_entry(
        self,
        source_file_uuid: str,
        received_date: datetime.date,
        message_idx: int,
        record_idx: int,
        data_mode: DataMode,
        quality_flags: int,
    ) -> tuple[str, str] | None:
        key = f"{source_file_uuid}__{received_date.isoformat()}"
        if "completed_entries_by_file" not in self._memory:
            self._memory["completed_entries_by_file"] = {}
        if key not in self._memory["completed_entries_by_file"]:
            self._memory["completed_entries_by_file"][key] = self._load_all_completed(
                source_file_uuid, received_date
            )
        return self._memory["completed_entries_by_file"][key][
            (message_idx, record_idx, data_mode, quality_flags)
        ]

    def _load_all_completed(
        self, source_file_uuid: str, received_date: datetime.date
    ) -> dict[tuple[int, int, DataMode, int], tuple[str, str] | None]:
        result: dict[tuple[int, int, DataMode, int], tuple[str, str] | None] = (
            defaultdict(lambda: None)
        )
        for row in NODBObservationData.find_all_by_source_file_raw(
            self._db,
            source_file_uuid,
            received_date,
            limit_fields=[
                "obs_uuid",
                "received_date",
                "message_idx",
                "record_idx",
                "data_mode",
                "quality_checks",
            ],
        ):
            result[
                (
                    int(row["message_idx"]),
                    int(row["record_idx"]),
                    DataMode(row["data_mode"]),
                    int(row["quality_checks"]),
                )
            ] = (row["obs_uuid"], row["received_date"])
        return result

    def create_completed_entry(
        self,
        record: ocproc2.ParentRecord,
        source_file_uuid: str,
        received_date: datetime.date,
        message_idx: int,
        record_idx: int,
        original_uuid: str | None = None,
    ) -> NODBCreationResult:
        data_mode = DataMode(
            record.metadata.best("CNODCDataMode", default="??", coerce=str)
        )
        quality_flags = record.metadata.best("CNODCQualityFlags", default=0, coerce=int)
        check_result = self._check_completed_entry(
            source_file_uuid,
            received_date,
            message_idx,
            record_idx,
            data_mode,
            quality_flags,
        )
        if check_result is not None:
            return NODBCreationResult(
                check_result[0],
                datetime.date.fromisoformat(check_result[1]),
                CreationResultType.COPY_EXISTS,
            )
        self._prune_platform_metadata(record)
        self._prune_mission_metadata(record)
        obs, obs_data, result = self.build_nodb_entry(
            record,
            source_file_uuid,
            received_date,
            message_idx,
            record_idx,
            original_uuid,
        )
        self._prep_obs.execute(obs)
        self._prep_obs_data.execute(obs_data)
        if result.relationships:
            for key, value in result.relationships.items():
                for obs_uuid, obs_date in value:
                    self.insert_relationship(obs, obs_uuid, obs_date, key)
        return result

    LEFT_STATE_MAPS: t.ClassVar[
        dict[RelationshipAction, ObservationRelationshipType]
    ] = {
        RelationshipAction.A_IS_DUPLICATE: ObservationRelationshipType.IS_DUPLICATE,
        RelationshipAction.A_IS_DELAYED_MODE: ObservationRelationshipType.IS_DELAYED_MODE,
        RelationshipAction.A_IS_BROADCAST: ObservationRelationshipType.IS_BROADCAST,
        RelationshipAction.A_IS_CORRECTION: ObservationRelationshipType.IS_CORRECTION,
        RelationshipAction.SUPPLEMENTAL: ObservationRelationshipType.IS_SUPPLEMENTAL,
        RelationshipAction.A_WAS_MERGED_FROM: ObservationRelationshipType.IS_MERGE,
        RelationshipAction.A_IS_NEWER: ObservationRelationshipType.IS_NEWER,
        RelationshipAction.A_IS_QC_VERSION: ObservationRelationshipType.IS_QC_VERSION,
    }

    RIGHT_STATE_MAPS: t.ClassVar[
        dict[RelationshipAction, ObservationRelationshipType]
    ] = {
        RelationshipAction.B_IS_DUPLICATE: ObservationRelationshipType.IS_DUPLICATE,
        RelationshipAction.B_IS_DELAYED_MODE: ObservationRelationshipType.IS_DELAYED_MODE,
        RelationshipAction.B_IS_CORRECTION: ObservationRelationshipType.IS_CORRECTION,
        RelationshipAction.B_IS_BROADCAST: ObservationRelationshipType.IS_BROADCAST,
        RelationshipAction.B_IS_NEWER: ObservationRelationshipType.IS_NEWER,
        RelationshipAction.B_IS_QC_VERSION: ObservationRelationshipType.IS_QC_VERSION,
    }

    def insert_relationship(
        self,
        obs: NODBObservation,
        other_obs_uuid: str,
        other_obs_date: datetime.date | str,
        action: RelationshipAction,
    ):
        relationship = None
        if action in self.LEFT_STATE_MAPS:
            relationship = NODBObservationRelationship(
                left_obs_uuid=obs.obs_uuid,
                left_received_date=obs.received_date,
                right_obs_uuid=other_obs_uuid,
                right_received_date=other_obs_date,
                relationship_type=self.LEFT_STATE_MAPS[action],
            )
        elif action in self.RIGHT_STATE_MAPS:
            relationship = NODBObservationRelationship(
                left_obs_uuid=other_obs_uuid,
                left_received_date=other_obs_date,
                right_obs_uuid=obs.obs_uuid,
                right_received_date=obs.received_date,
                relationship_type=self.RIGHT_STATE_MAPS[action],
            )
        if relationship is not None and not relationship.exists(self._db):
            self._db.insert_object(relationship)

    def build_nodb_entry(
        self,
        record: ocproc2.ParentRecord,
        source_file_uuid: str,
        received_date: datetime.date,
        message_idx: int,
        record_idx: int,
        original_uuid: str | None = None,
    ) -> tuple[NODBObservation, NODBObservationData, NODBCreationResult]:
        self.finalize(record, True)
        obs_data = NODBObservationData()
        obs_data.obs_uuid = original_uuid or str(uuid.uuid4())
        obs_data.received_date = received_date
        record.metadata["CNODCID"] = (
            f"{obs_data.received_date.strftime('%Y%m%d')}/{obs_data.obs_uuid}"
        )
        obs_data.message_idx = message_idx
        obs_data.record_idx = record_idx
        obs_data.source_file_uuid = source_file_uuid
        obs_data.record = record

        obs = NODBObservation()
        obs.obs_uuid = obs_data.obs_uuid
        obs.received_date = obs_data.received_date
        obs.update_from_record(record)

        return obs, obs_data, self.check_for_relationships(record, obs_data)

    def check_for_relationships(
        self, record: ocproc2.ParentRecord, obs_data: NODBObservationData
    ) -> NODBCreationResult:

        result = CreationResultType.NEW
        relationships: dict[RelationshipAction, set[tuple[str, datetime.date]]] = {}

        if record.metadata.has_value("CNODCRelationships"):
            relationships_list = RelationshipAction.decode_actions(
                record.metadata["CNODCRelationships"].value
            )
            for obs_uuid, obs_date, rel_type, _ in relationships_list:
                if rel_type not in relationships:
                    relationships[rel_type] = set()
                relationships[rel_type].add((obs_uuid, obs_date))

            if any(x.is_duplicate() for x in relationships):
                result = CreationResultType.DUPLICATE
            elif any(x.is_update() for x in relationships):
                result = CreationResultType.UPDATE
            elif RelationshipAction.MERGE in relationships:
                result = CreationResultType.MERGE
        return NODBCreationResult(
            obs_data.obs_uuid, obs_data.received_date, result, relationships
        )

    def finalize(self, record: ocproc2.BaseRecord, is_top_level: bool = True):
        for key in record.metadata:
            self._finalize_value(record.metadata[key])
        for key in record.parameters:
            self._finalize_value(record.parameters[key])
        for key in record.coordinates:
            self._finalize_value(record.coordinates[key])
        for rec in record.iter_subrecords():
            self.finalize(rec, False)

    def _finalize_value(self, value: ocproc2.AbstractElement):
        if "WorkingQuality" in value.metadata:
            wq_map: dict[str, int] = {}
            for wq in value.metadata["WorkingQuality"].all_values():
                if wq.is_empty():
                    continue
                protocol = wq.metadata.best("TestProtocol", coerce=str, default="")
                wq_value: int = wq.to_int()
                if protocol not in wq_map or Quality.new_quality_allowed(
                    wq_value, wq_map[protocol]
                ):
                    wq_map[protocol] = wq_value
            for protocol, val in wq_map.items():
                value.metadata.append_element_to(
                    "Quality", SingleElement(val, TestProtocol=protocol)
                )
        if isinstance(value, ocproc2.MultiElement):
            for v in value.values():
                self._finalize_value(v)

    def _prune_platform_metadata(self, record: ocproc2.ParentRecord):
        self._prune_metadata(
            record,
            "CNODCPlatform",
            "metadata:platform",
            functools.partial(
                NODBPlatform.find_by_uuid,
                limit_fields=(
                    "metadata",
                    "wmo_id",
                    "wigos_id",
                    "platform_name",
                    "platform_id",
                    "service_start_date",
                    "service_end_date",
                    "map_to_uuid",
                ),
            ),
        )

    def _prune_mission_metadata(self, record: ocproc2.ParentRecord):
        self._prune_metadata(
            record,
            "CNODCMission",
            "metadata:mission",
            functools.partial(
                NODBMission.find_by_uuid,
                limit_fields=(
                    "metadata",
                    "mission_id",
                ),
            ),
        )

    def _get_object_with_cache(
        self, record: ocproc2.ParentRecord, lookup_key_name: str, finder: t.Callable
    ):
        obj_uuid = record.metadata.best(lookup_key_name, coerce=str, default=None)
        if obj_uuid is None:
            return None, None
        if lookup_key_name not in self._memory:
            self._memory[lookup_key_name] = {}
        if obj_uuid not in self._memory[lookup_key_name]:
            self._memory[lookup_key_name][obj_uuid] = finder(self._db, obj_uuid)
        return obj_uuid, self._memory[lookup_key_name][obj_uuid]

    def _prune_metadata(
        self,
        record: ocproc2.ParentRecord,
        lookup_key_name,
        group_name,
        finder: t.Callable,
    ):
        obj_uuid, obj = self._get_object_with_cache(record, lookup_key_name, finder)
        if obj is None:
            return
        unloaded = obj.metadata
        changed = False
        remove_keys = []
        for element_name in record.metadata:
            element_group = self.ontology.group_name(element_name)
            if element_group == group_name:
                if element_name not in unloaded:
                    unloaded[element_name] = record.metadata[element_name].to_mapping()
                    changed = True
                    remove_keys.append(element_name)
                elif (
                    unloaded[element_name] == record.metadata[element_name].to_mapping()
                ):
                    remove_keys.append(element_name)
        for element_name in remove_keys:
            del record.metadata[element_name]
        if changed:
            obj = finder(self._db, obj_uuid, lock_type=LockType.FOR_NO_KEY_UPDATE)
            obj.metadata = unloaded
            self._db.update_object(obj)
            self._memory[lookup_key_name][obj_uuid] = obj

    def create_working_entry_from_source_file(
        self,
        record: ocproc2.ParentRecord,
        message_idx: int,
        record_idx: int,
        source_file: NODBSourceFile,
    ) -> str | None:
        return self.create_working_entry(
            record=record,
            message_idx=message_idx,
            record_idx=record_idx,
            source_file_uuid=source_file.source_uuid,
            received_date=source_file.received_date,
        )

    def create_working_entry(
        self,
        record: ocproc2.ParentRecord,
        source_file_uuid: str,
        received_date: datetime.date,
        message_idx: int,
        record_idx: int,
        data_mode: DataMode | None = None,
        quality_flags: int | None = None,
    ) -> str | None:
        data_mode = data_mode or DataMode(
            record.metadata.best("CNODCDataMode", default="??", coerce=str)
        )
        quality_flags = (quality_flags or 0) | record.metadata.best("CNODCQualityFlags", default=0, coerce=int)
        check = NODBWorkingRecord.find_by_source_info(
            self._db,
            source_file_uuid=source_file_uuid,
            source_received_date=received_date,
            message_idx=message_idx,
            record_idx=record_idx,
            data_mode=data_mode,
            quality_checks=quality_flags,
            key_only=True,
        )
        if check is not None:
            return None
        working_record = self.build_nodb_working_entry(
            record=record,
            source_file_uuid=source_file_uuid,
            received_date=received_date,
            message_idx=message_idx,
            record_idx=record_idx,
        )
        self._db.insert_object(working_record)
        return working_record.working_uuid

    def build_nodb_working_entry(
        self,
        record: ocproc2.ParentRecord,
        source_file_uuid: str,
        received_date: datetime.date,
        message_idx: int,
        record_idx: int,
    ) -> NODBWorkingRecord:
        working_record = NODBWorkingRecord()
        working_record.working_uuid = str(uuid.uuid4())
        working_record.received_date = received_date
        working_record.message_idx = message_idx
        working_record.record_idx = record_idx
        working_record.source_file_uuid = source_file_uuid
        working_record.record = record
        return working_record

    @staticmethod
    def ensure_source_file(db: NODBInstance,
                           file_path: str,
                           file_name: str,
                           source_name: str | None = None,
                           program_name: str | None = None,
                           source_file_identifier: str | None = None,
                           source_file_version: int | None = None,
                           last_modified_date: datetime.datetime | None = None) -> NODBSourceFile:
        source_file = NODBSourceFile.find_by_source_path(db, file_path)
        if source_file is None:
            source_file = NODBSourceFile(
                source_path=file_path,
                received_date=last_modified_date or AwareDateTime.utcnow().strftime("%Y-%m-%d"),
                status = SourceFileStatus.NEW,
                file_name=file_name,
                source_name=source_name or None,
                program_name=program_name or None,
                source_file_identifier=source_file_identifier or None,
                source_file_version=source_file_version,
            )
            if source_file_identifier and source_file_version is None:
                if last_modified_date is not None:
                    source_file.source_file_version = int(last_modified_date.isoformat("%Y%m%d%H%M%S"))
                else:
                    version = 0
                    for sf in NODBSourceFile.find_by_identifier(db, source_file_identifier):
                        if sf.source_file_version and sf.source_file_version > version:
                            version = sf.source_file_version
                    source_file.source_file_version = version + 1
            db.insert_object(source_file)
            db.commit()
        return source_file
