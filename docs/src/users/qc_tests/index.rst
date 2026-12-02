QC Tests
========

.. toctree::
   :maxdepth: 1
   :caption: Contents:

   integrity


Quality control tests ensure that data is in the correct format.
This implementation is mostly aimed at automated real-time QC processes.

They are generally structured as a class which implements :py:class:`pipeman.programs.qc.base.QualityController` or
one of its subclasses. The class is defined by a ``test_protocol`` which is a set of
tests that come from the same standard, and by a ``test_name`` which is the name of the test
itself.

Each QC test defines a series of reviews, which are applied against any relevant element.
A review may be applied more than one time if there is more than one relevant element.
Many QC tests only have one review, but some have more than one.

Each possible way a test might fail is given a specific message.
This is a plain string that just identifies which precise condition failed.

The outcome of a QC test is a series of actions that are applied to the record.
These actions may be marked as "reviewable". If so, they are reviewed by the user before they are applied.
The user may choose to change the actions, remove them, or apply other actions.

Once any user review is complete, the actions are applied to the record and it is returned to its processing pipeline.

In building a QC test, you will generally want to follow the following steps:

1. Start a review with the correct failure flag and element to apply the flag to.
2. Confirm that the element (and any supporting elements) are present and still valid enough for the test.
3. Perform any necessary calculations to run the test.
3. Run your tests, assigning each failure condition a given message. The assert methods in the class help, but you can also use ``report_qc_error`` to report a failure.

If you need to add additional actions, you can write a more custom test.

A Basic Review
--------------

This example shows how to perform a basic check. It uses a silly example that requires the temperatures be provided
with units of ``K``.

.. code-block:: python

    # this method is called automatically on every individual element.
    # the QC test harness will drill down the entire record for you.
    def single_element_check(self, ref: SingleElementRef):

        # This begins a review of the given element reference (which may also be a list of such references)
        # If the review fails, the flag 4 is applied to the element automatically.
        with self.review("review_name", ref, fail_flag=4) as ctx:

            # This checks if the element has already failed a previous review
            ctx.check_review_already_complete()

            # this is the name of the element
            if ref.element_name == "Temperature":

                # in this (silly) test, we ensure that any Temperature element has a units of "K"
                # otherwise, an error with the message "not_in_kelvin" will be recorded.
                self.assertEqual(ref.element.metadata.best("Units", default=None), "K", msg="not_in_kelvin")
