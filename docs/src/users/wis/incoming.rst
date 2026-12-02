Incoming Files
==============

WIS messages are currently transitioning from the older GTS format to the new WIS 2.0 format.
This will involve several major changes and the system is set up to handle either format.

Key Notes
---------
1. BUFR will be the main encoding for data in WIS 2.0. TAC forms will no longer be supported.
2. The GTS abbreviated header (i.e. ``TTAAii CCCC YYGGgg [BBB]``) is no longer mandatory in WIS 2.0 (though it may be present for GTS compatibility).
3. WIS 2.0 messages are distributed as JSON payloads with information about where the data is available along with key metadata.
4. In Canada, ECCC will use Sarracenia to distribute the WIS 2.0 messages. This has a different format from WIS 2.0, but is also a JSON payload.

JSON Payload Details
--------------------

.. list-table::
   :header-rows: 1

   - * WIS 2.0
     * Sarracenia
     * GTS
     * Notes
   - * ``id``
     * ``id``
     * N/A
     * UUID generated for the message itself
   - * ``type``
     * ``type``
     * N/A
     * Always ``Feature`` for GeoJSON compliance
   - * ``conformsTo``
     * ``conformsTo``
     * N/A
     * Version of WNM
   - * ``geometry``
     * ``geometry``
     * ii
     * Geospatial location of the data / metadata (point, polygon, or null) - may contain a height
   - * ``properties.pubtime``
     * ``pubTime``
     * N/A
     * Notification published time (RFC-3339 format in UTC). Updated when the content changes.
   - * ``properties.data_id``
     * ``data_id``
     * N/A
     * A unique identifier defined by the producer, must be unique within the scope of the dataset
   - * ``properties.metadata_id``
     * ``metadata_id``
     * N/A
     * Identifier for associated metadata record, should be the WCMP dataset discovery metadata record - this we make when we build the profile with ECCC
   - * ``properties.producer``
     * ``producer``
     * N/A
     * Identifier for original provider if not the centre (looks like country level)
   - * ``properties.global-cache``
     * ``global-cache``
     * N/A
     * Centre identifier providing this notification
   - * ``properties.datetime``
     * ``datetime``
     * YYGGgg
     * Observation time (for a specific point in time) or null if observation is not date/timed
   - * ``properties.start_datetime``
     * ``start_datetime``
     * N/A
     * Start time of the data being published (for a range)
   - * ``properties.end_datetime``
     * ``end_datetime``
     * N/A
     * End time of the data being published (for a range)
   - * ``properties.cache``
     * ``cache``
     * N/A
     * Should the global caches cache this message (defaults to ``true``)
   - * ``properties.integrity``
     * ``identity``
     * N/A
     * Checksum for the file (has ``method`` and ``value`` keys)
   - * ``properties.content``
     * ``content``
     * N/A
     * Can embed small files (4 KiB or less) in the message and text messages only
   - * ``links``
     * ``baseUrl`` and ``relPath``
     * N/A
     * Online linkages (sarracenia only passes the actual download, not the whole set of links)
   - *
     * ``topic``
     * TTAA and CCCC
     * Topic that this message was broadcast under
   - *
     * ``mtime``
     * N/A
     * Time the file was last modified (may not be available)

References
----------
* `WIS 2.0 Notification Message Standard <https://wmo-im.github.io/wis2-notification-message/standard/wis2-notification-message-STABLE.html>`__
* `Sarracenia <https://github.com/MetPX/sarracenia>`__
* `Sarracenia Message Format <https://metpx.github.io/sarracenia/Reference/sr_post.7.html>`__
* `WIS 2.0 Transition Guide <https://community.wmo.int/site/knowledge-hub/programmes-and-initiatives/wmo-information-system-wis/wis-publications/about-wis2-transition-guide>`__
* `GTS Abbreviated Header Guide <https://www.weather.gov/tg/headef>`__
