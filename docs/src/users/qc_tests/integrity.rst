Integrity Check
===============

.. list-table::
   :header-rows: 0

   - * Class
     * :py:class:`pipeman.programs.qc.integrity.NODBIntegrityChecker`
   - * Test Identifier
     * ``nodb.integrity_check``

This QC test examines an OCPROC2 record to ensure it meets the expected structure.


Failure Conditions
------------------

.. list-table::
   :header-rows: 1

   - * Review
     * Message
     * QC Flag
     * Conditions
   - * ``valid_data_type``
     * ``missing_data_type``
     * -1
     * If the OCPROC2 element does not have a data type in the vocabulary.
   - * ``valid_data_type``
     * ``invalid_datetime``
     * -1
     * If the OCPROC2 element should contain a datetime and the value is not a valid ISO formatted datetime string.
   - * ``valid_data_type``
     * ``invalid_date``
     * -1
     * If the OCPROC2 element should contain a date and the value is not a valid ISO formatted date or datetime string.
   - * ``valid_data_type``
     * ``invalid_integer``
     * -1
     * If the OCPROC2 element should contain an integer and the value cannot be coerced exactly to an integer.
   - * ``valid_data_type``
     * ``invalid_number``
     * -1
     * If the OCPROC2 element should contain a number and the value cannot be coerced to a floating-point number.
   - * ``valid_data_type``
     * ``invalid_string``
     * -1
     * If the OCPROC2 element should contain a string and the value cannot be coerced to a string (essentially only lists fail this).
   - * ``valid_data_type``
     * ``invalid_list``
     * -1
     * If the OCPROC2 element should contain a list and the value is not a list.
   - * ``valid_data_type``
     * ``invalid_duration``
     * -1
     * If the OCPROC2 element should contain an ISO duration and the value is not a valid ISO formatted duration string.
   - * ``valid_data_type``
     * ``invalid_data_type``
     * -1
     * If the OCPROC2 data type is not recognized.
   - * ``compatible_units``
     * ``missing_units``
     * -1
     * If the element should have units and it does not.
   - * ``compatible_units``
     * ``incompatible_units``
     * -1
     * If the element has units but they cannot be transformed into the preferred units listed in the vocabulary.
   - * ``valid_range``
     * ``value_too_small``
     * -1
     * If the element defines a minimum value and the given value is below it.
   - * ``valid_range``
     * ``value_too_large``
     * -1
     * If the element defines a maximum value and the given value is above it.
   - * ``valid_range``
     * ``value_not_allowed``
     * -1
     * If the element defines a set of allowed values and the given value is not in it.
   - * ``valid_range``
     * ``invalid_data_type_for_allowed``
     * -1
     * If the element defines a set of allowed values, but the data type is not integer or string.
   - * ``valid_recordset_type``
     * ``invalid_recordset_type``
     * -1
     * If the recordset type is not a valid one.
   - * ``valid_subrecord_coordinates``
     * ``missing_recordset_coordinates``
     * -1
     * If a sub-record is missing one of the mandatory coordinates based on its recordset type.
   - * ``valid_element``
     * ``invalid_element_name``
     * -1
     * If the element name is not defined in the vocabulary.
   - * ``valid_element``
     * ``invalid_group``
     * -1
     * If the element is in the wrong group according to the vocabulary.
   - * ``multivalue_allowed``
     * ``multivalue_not_allowed``
     * -1
     * If the element is multi-valued but this is not allowed for the element name.
   - * ``multivalue_allowed``
     * ``multivalue_must_contain_values``
     * -1
     * If the element is multi-valued but does not contain other element values.
   - * ``multivalue_allowed``
     * ``multivalue_must_contain_at_least_two_values``
     * -1
     * If the element is multi-valued but only contains one other value.
