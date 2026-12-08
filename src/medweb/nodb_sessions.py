from gcflask.auth import SessionStore
from gcflask.user import current_user
from medsutil.awaretime import AwareDateTime
from autoinject import injector, auto

from nodb.access import NODBSession
from nodb.interface import NODB

class NODBSessionStore(SessionStore):

    nodb: NODB = auto()

    @injector.construct
    def __init__(self):
        super().__init__()

    def _persist_session(self, session_id: str, valid_until: AwareDateTime):
        with self.nodb as db:
            session = NODBSession(
                session_id=session_id,
                start_time=AwareDateTime.utcnow(),
                expiry_time=valid_until,
                user_id=current_user().get_id(),
                session_data={}
            )
            db.insert_object(session)
            db.commit()

    def _invalidate_session(self, session_id: str):
        with self.nodb as db:
            db.delete_session(session_id)
            db.commit()

    def _refresh_session(self, session_id: str, valid_until: AwareDateTime):
        with self.nodb as db:
            session = NODBSession.find_by_session_id(db, session_id)
            if session is not None:
                session.expiry_time = valid_until
                db.update_object(session)
                db.commit()

    def _get_session_info(self, session_id: str):
        with self.nodb as db:
            session = NODBSession.find_by_session_id(db, session_id)
            if session:
                return True, session.expiry_time
        return False, None
