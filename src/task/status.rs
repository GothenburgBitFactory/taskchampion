/// The status of a task, as defined by the task data model.
#[derive(Debug, PartialEq, Eq, Clone, strum_macros::Display)]
#[repr(C)]
pub enum Status {
    Pending,
    Completed,
    Deleted,
    Recurring,
    #[cfg(feature = "iterative-tasks")]
    Iterative,
    /// Unknown signifies a status in the task DB that was not
    /// recognized.  This supports forward-compatibility if a
    /// new status is added.  Tasks with unknown status should
    /// be ignored (but not deleted).
    Unknown(String),
}

impl Status {
    /// Get a Status from the string value in a TaskMap.
    ///
    /// The value must match exactly, including case. Any other value results in
    /// [`Status::Unknown`] containing that value. This includes "iterative" when the
    /// `iterative-tasks` feature is not enabled.
    pub fn from_taskmap(s: &str) -> Status {
        match s {
            "pending" => Status::Pending,
            "completed" => Status::Completed,
            "deleted" => Status::Deleted,
            "recurring" => Status::Recurring,
            #[cfg(feature = "iterative-tasks")]
            "iterative" => Status::Iterative,
            v => Status::Unknown(v.to_string()),
        }
    }

    /// Get the string value for this status to use in the TaskMap.
    ///
    /// This is the inverse of [`Status::from_taskmap`]. Note that it differs from the `Display`
    /// implementation, which gives the name of the variant, such as "Pending".
    pub fn to_taskmap(&self) -> &str {
        match self {
            Status::Pending => "pending",
            Status::Completed => "completed",
            Status::Deleted => "deleted",
            Status::Recurring => "recurring",
            #[cfg(feature = "iterative-tasks")]
            Status::Iterative => "iterative",
            Status::Unknown(v) => v.as_ref(),
        }
    }

    /// Does this status belong in the working set.
    pub(crate) fn in_working_set(&self) -> bool {
        match self {
            Status::Pending | Status::Recurring => true,
            #[cfg(feature = "iterative-tasks")]
            Status::Iterative => true,
            _ => false,
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use pretty_assertions::assert_eq;

    #[test]
    fn to_taskmap() {
        assert_eq!(Status::Pending.to_taskmap(), "pending");
        assert_eq!(Status::Completed.to_taskmap(), "completed");
        assert_eq!(Status::Deleted.to_taskmap(), "deleted");
        assert_eq!(Status::Recurring.to_taskmap(), "recurring");
        #[cfg(feature = "iterative-tasks")]
        assert_eq!(Status::Iterative.to_taskmap(), "iterative");
        assert_eq!(Status::Unknown("wishful".into()).to_taskmap(), "wishful");
    }

    #[test]
    fn from_taskmap() {
        assert_eq!(Status::from_taskmap("pending"), Status::Pending);
        assert_eq!(Status::from_taskmap("completed"), Status::Completed);
        assert_eq!(Status::from_taskmap("deleted"), Status::Deleted);
        assert_eq!(Status::from_taskmap("recurring"), Status::Recurring);
        #[cfg(feature = "iterative-tasks")]
        assert_eq!(Status::from_taskmap("iterative"), Status::Iterative);
        #[cfg(not(feature = "iterative-tasks"))]
        {
            assert_eq!(
                Status::from_taskmap("iterative"),
                Status::Unknown("iterative".into())
            );
            assert!(!Status::from_taskmap("iterative").in_working_set());
        }
        assert_eq!(
            Status::from_taskmap("something-else"),
            Status::Unknown("something-else".into())
        );
    }

    #[test]
    fn unknown_round_trip() {
        for s in ["waiting", "Pending", "pend", ""] {
            let status = Status::from_taskmap(s);
            assert_eq!(status, Status::Unknown(s.into()));
            assert_eq!(status.to_taskmap(), s);
        }
    }

    #[test]
    fn display() {
        assert_eq!(format!("{}", Status::Pending), "Pending");
        assert_eq!(format!("{}", Status::Completed), "Completed");
        assert_eq!(format!("{}", Status::Deleted), "Deleted");
        assert_eq!(format!("{}", Status::Recurring), "Recurring");
        #[cfg(feature = "iterative-tasks")]
        assert_eq!(format!("{}", Status::Iterative), "Iterative");
        assert_eq!(format!("{}", Status::Unknown("wishful".into())), "Unknown");
    }
}
