WIS JSON Format
===============

To ensure metadata is appropriately preserved, we represent GTS and WIS 2.0 messages in WIS JSON format.
This format allows for arbitrary metadata to be stored alongside the content of a message.

File Structure
--------------

The file structure is as follows:

.. list-table::
   :header-rows: 1

   - * Octet
     * Name
     * Content
   - * 1 - 4
     * Format Identifier
     * ``WJSN`` indicating this is a WIS JSON file
   - * 5 - ``n``
     * Metadata Length ``a``
     * A VLQ-encoded integer with the length of the metadata section
   - * ``n`` - ``n+a``
     * Metadata  Content
     * JSON-encoded metadata content, which will be a ``dict[str, str | int]``
   - * ``n+a`` - ``m``
     * Content Length ``b``
     * A VLQ-encoded integer with the length of the content section
   - * ``m`` - ``m+b``
     * Content
     * Original binary-encoded content (typically BUFR, may be a TAC form)

Metadata
--------
message_type
  Set to ``1`` for BUFR, ``2`` for GRIB, and ``3`` for TAC. ``0`` indicates unknown.

gts1_designator
  The ``TTAAii`` section of the GTS abbreviated header.
  May be set from an actual header of a GTS message or the ``properties.gts.ttaaii`` value of a WIS 2.0 message.

gts1_processing_centre
  The ``CCCC`` section of the GTS abbreviated header.
  May be set from an actual header of a GTS message or the ``properties.gts.cccc`` value of a WIS 2.0 message.

gts1_reporting_time
  The ``YYGGgg`` section of the GTS abbreviated header.
  May be set from an actual header of a GTS message or the ``properties.gts.yygggg`` value of a WIS 2.0 message.

gts1_optional_group
  The ``BBB`` optional section of the GTS abbreviated header.
  May be set from an actual header of a GTS message or the ``properties.gts.bbb`` value of a WIS 2.0 message.

received_date
  The date and time the message was received.
  For GTS messages, this is extrapolated from the date we received the message and the ``gts1_reporting_time``.
  For WIS 2.0 messages, this is taken from ``properties.pubTime``.
  If either of these don't produce a sensible datetime, the current one is used.

wis2_topic
  The topic that the WIS 2.0 message was broadcast under.

wis2_data_identifier
  The ``properties.data_id`` that the WIS 2.0 message was sent with.

wis2_dataset_identifier
  The ``properties.metadata_id`` that the WIS 2.0 message was sent with.

wis2_producer
  The ``properties.producer`` that the WIS 2.0 message was sent with.

wis2_message_id
  The ``properties.id`` that the WIS 2.0 message was sent with.


References
----------
* `./incoming`
* `py:func:medsutil.vlq.vlq_encode`
