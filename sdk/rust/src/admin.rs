use crate::wire::Interval;
use crate::*;

#[derive(Clone, Copy, Debug)]
pub struct ConsumerGroupOptions<'a> {
    pub filters: &'a [&'a str],
    pub ack_timeout: Duration,
    /// 0 to 100, or `UNLIMITED_RETRIES`.
    pub max_retries: i32,
    pub retry_delay: Duration,
    pub retry_max: Duration,
    pub required: bool,
    pub capacity: Option<i64>,
    pub window_seconds: i32,
}

/// Retries an event until it succeeds, expires or is cancelled.
pub const UNLIMITED_RETRIES: i32 = -1;

impl ConsumerGroupOptions<'_> {
    pub(crate) fn max_retries(&self) -> Option<i32> {
        (self.max_retries != UNLIMITED_RETRIES).then_some(self.max_retries)
    }
}

impl Default for ConsumerGroupOptions<'_> {
    fn default() -> Self {
        Self {
            filters: &["*"],
            ack_timeout: Duration::from_secs(900),
            max_retries: 0,
            retry_delay: Duration::from_secs(1),
            retry_max: Duration::from_secs(300),
            required: false,
            capacity: None,
            window_seconds: 1,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GroupState {
    Active,
    Paused,
    Draining,
    Stopped,
    Cancelled,
}

impl GroupState {
    fn sql(self) -> &'static str {
        match self {
            Self::Active => "ACTIVE",
            Self::Paused => "PAUSED",
            Self::Draining => "DRAINING",
            Self::Stopped => "STOPPED",
            Self::Cancelled => "CANCELLED",
        }
    }
}

impl Queue {
    /// Requires write access to the lane table.
    pub async fn create_lane(&self, lane: LaneId) -> Result<bool> {
        let statement = self
            .inner
            .statement("INSERT INTO tammarpg.lane(lane_id) VALUES ($1) ON CONFLICT DO NOTHING")
            .await?;
        Ok(self.inner.client.execute(&statement, &[&lane]).await? == 1)
    }

    pub async fn create_consumer_group(
        &self,
        lane: LaneId,
        group: &str,
        options: ConsumerGroupOptions<'_>,
    ) -> Result<i64> {
        check_name(group, 128)?;
        let ack = Interval::positive(options.ack_timeout)?;
        let retry = Interval::new(options.retry_delay)?;
        let retry_max = Interval::new(options.retry_max)?;
        let window = Interval::seconds(options.window_seconds)?;
        self.scalar(
            "SELECT tammarpg.create_consumer_group($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
            &[
                &lane,
                &group,
                &options.filters,
                &ack,
                &options.max_retries(),
                &retry,
                &retry_max,
                &options.required,
                &options.capacity,
                &window,
            ],
        )
        .await
    }

    pub async fn set_consumer_filters(
        &self,
        lane: LaneId,
        group: &str,
        filters: &[&str],
    ) -> Result<()> {
        check_name(group, 128)?;
        self.row(
            "SELECT tammarpg.set_consumer_filters($1,$2,$3)",
            &[&lane, &group, &filters],
        )
        .await?;
        Ok(())
    }

    pub async fn set_consumer_rate(
        &self,
        lane: LaneId,
        group: &str,
        capacity: Option<i64>,
        window_seconds: i32,
    ) -> Result<()> {
        check_name(group, 128)?;
        let window = Interval::seconds(window_seconds)?;
        self.row(
            "SELECT tammarpg.set_consumer_rate($1,$2,$3,$4)",
            &[&lane, &group, &capacity, &window],
        )
        .await?;
        Ok(())
    }

    pub async fn pause_consumer_group(&self, lane: LaneId, group: &str) -> Result<()> {
        check_name(group, 128)?;
        self.row(
            "SELECT tammarpg.pause_consumer_group($1,$2)",
            &[&lane, &group],
        )
        .await?;
        Ok(())
    }

    pub async fn resume_consumer_group(&self, lane: LaneId, group: &str) -> Result<()> {
        check_name(group, 128)?;
        self.row(
            "SELECT tammarpg.resume_consumer_group($1,$2)",
            &[&lane, &group],
        )
        .await?;
        Ok(())
    }

    /// Creates a budget shared by all lanes attached to this group.
    pub async fn create_group(
        &self,
        key: &str,
        capacity: Option<i64>,
        window_seconds: i32,
    ) -> Result<()> {
        check_name(key, 256)?;
        let window = Interval::seconds(window_seconds)?;
        self.row(
            "SELECT tammarpg.create_group($1,$2,$3)",
            &[&key, &capacity, &window],
        )
        .await?;
        Ok(())
    }

    pub async fn set_group_rate(
        &self,
        key: &str,
        capacity: Option<i64>,
        window_seconds: i32,
    ) -> Result<()> {
        check_name(key, 256)?;
        let window = Interval::seconds(window_seconds)?;
        self.row(
            "SELECT tammarpg.set_group_rate($1,$2,$3)",
            &[&key, &capacity, &window],
        )
        .await?;
        Ok(())
    }

    pub async fn set_group_state(&self, key: &str, state: GroupState) -> Result<()> {
        check_name(key, 256)?;
        self.row(
            "SELECT tammarpg.set_group_state($1,$2)",
            &[&key, &state.sql()],
        )
        .await?;
        Ok(())
    }

    pub async fn pause_group(&self, key: &str) -> Result<()> {
        check_name(key, 256)?;
        self.row("SELECT tammarpg.pause_group($1)", &[&key]).await?;
        Ok(())
    }

    pub async fn resume_group(&self, key: &str) -> Result<()> {
        check_name(key, 256)?;
        self.row("SELECT tammarpg.resume_group($1)", &[&key])
            .await?;
        Ok(())
    }

    pub async fn attach_group(&self, lane: LaneId, key: &str) -> Result<()> {
        check_name(key, 256)?;
        self.row("SELECT tammarpg.attach_group($1,$2)", &[&lane, &key])
            .await?;
        Ok(())
    }

    pub async fn detach_group(&self, lane: LaneId, key: &str) -> Result<()> {
        check_name(key, 256)?;
        self.row("SELECT tammarpg.detach_group($1,$2)", &[&lane, &key])
            .await?;
        Ok(())
    }

    pub async fn set_lane_groups(&self, lane: LaneId, keys: &[&str]) -> Result<()> {
        for key in keys {
            check_name(key, 256)?;
        }
        self.row("SELECT tammarpg.set_lane_groups($1,$2)", &[&lane, &keys])
            .await?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LanePhase {
    Active,
    Hibernating,
    Hibernated,
    Resuming,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GroupPhase {
    State(GroupState),
    Hibernation(LanePhase),
}

#[derive(Debug)]
pub struct GroupInfo {
    pub key: String,
    pub state: GroupState,
    pub capacity: Option<i64>,
    pub window_seconds: i32,
    pub used: i64,
    pub hold_until: Option<DateTime<Utc>>,
}

#[derive(Debug)]
pub struct GroupHibernation {
    pub key: String,
    pub state: GroupState,
    pub after_seconds: Option<i32>,
    pub paused_at: Option<DateTime<Utc>>,
    pub due_at: Option<DateTime<Utc>>,
    pub phase: GroupPhase,
    pub lanes: i64,
    pub sleeping: i64,
    pub pending: i64,
}

#[derive(Debug)]
pub struct GroupMaintenance {
    pub lane: LaneId,
    pub phase: LanePhase,
    pub changed: i32,
}

#[derive(Clone, Copy, Debug)]
pub struct LanePage {
    pub after: Option<LaneId>,
    pub limit: i32,
}

impl GroupState {
    fn parse(state: &str) -> Result<Self> {
        Ok(match state {
            "ACTIVE" => Self::Active,
            "PAUSED" => Self::Paused,
            "DRAINING" => Self::Draining,
            "STOPPED" => Self::Stopped,
            "CANCELLED" => Self::Cancelled,
            _ => return Err(Error::Wire("unknown group state")),
        })
    }
}

impl LanePhase {
    fn parse(phase: &str) -> Result<Self> {
        Ok(match phase {
            "ACTIVE" => Self::Active,
            "HIBERNATING" => Self::Hibernating,
            "HIBERNATED" => Self::Hibernated,
            "RESUMING" => Self::Resuming,
            _ => return Err(Error::Wire("unknown lane phase")),
        })
    }
}

impl Queue {
    pub async fn configure_group_scale(&self, key: &str, quantum: i32) -> Result<()> {
        check_name(key, 256)?;
        self.row(
            "SELECT tammarpg.configure_group_scale($1,$2)",
            &[&key, &quantum],
        )
        .await?;
        Ok(())
    }

    /// Schedules storage hibernation after a group is paused. None disables it.
    pub async fn set_group_hibernation(&self, key: &str, after_seconds: Option<i32>) -> Result<()> {
        check_name(key, 256)?;
        let after = after_seconds
            .map(|seconds| {
                let seconds = u64::try_from(seconds)
                    .map_err(|_| Error::InvalidInput("hibernation delay must be nonnegative"))?;
                Interval::new(Duration::from_secs(seconds))
            })
            .transpose()?;
        self.row(
            "SELECT tammarpg.set_group_hibernation($1,$2)",
            &[&key, &after],
        )
        .await?;
        Ok(())
    }

    pub async fn group_hibernation(&self, key: &str) -> Result<Option<GroupHibernation>> {
        check_name(key, 256)?;
        self.optional_row(
            "SELECT group_key,state,after_seconds,paused_at,due_at,phase,lanes,sleeping,pending \
             FROM tammarpg.group_hibernation WHERE group_key=$1",
            &[&key],
        )
        .await?
        .map(|row| {
            let phase: &str = row.try_get(5)?;
            let phase = match phase {
                "HIBERNATING" | "HIBERNATED" | "RESUMING" => {
                    GroupPhase::Hibernation(LanePhase::parse(phase)?)
                }
                _ => GroupPhase::State(GroupState::parse(phase)?),
            };
            Ok(GroupHibernation {
                key: row.try_get(0)?,
                state: GroupState::parse(row.try_get(1)?)?,
                after_seconds: row.try_get(2)?,
                paused_at: row.try_get(3)?,
                due_at: row.try_get(4)?,
                phase,
                lanes: row.try_get(6)?,
                sleeping: row.try_get(7)?,
                pending: row.try_get(8)?,
            })
        })
        .transpose()
    }

    pub async fn maintain_groups(&self, limit: i32) -> Result<Option<GroupMaintenance>> {
        check_limit(limit, 10_000)?;
        self.optional_row(
            "SELECT lane_id,phase,changed FROM tammarpg.maintain_groups($1)",
            &[&limit],
        )
        .await?
        .map(|row| {
            Ok(GroupMaintenance {
                lane: row.try_get(0)?,
                phase: LanePhase::parse(row.try_get(1)?)?,
                changed: row.try_get(2)?,
            })
        })
        .transpose()
    }

    pub async fn group_info(&self, key: &str) -> Result<Option<GroupInfo>> {
        check_name(key, 256)?;
        self.optional_row(
            "SELECT group_key,state,capacity,window_seconds,used,hold_until \
             FROM tammarpg.group_info WHERE group_key=$1",
            &[&key],
        )
        .await?
        .map(|row| {
            Ok(GroupInfo {
                key: row.try_get(0)?,
                state: GroupState::parse(row.try_get(1)?)?,
                capacity: row.try_get(2)?,
                window_seconds: row.try_get(3)?,
                used: row.try_get(4)?,
                hold_until: row.try_get(5)?,
            })
        })
        .transpose()
    }

    pub async fn lane_groups(&self, lane: LaneId) -> Result<Vec<String>> {
        self.rows(
            "SELECT group_key FROM tammarpg.group_members WHERE lane_id=$1 ORDER BY group_key",
            &[&lane],
        )
        .await?
        .iter()
        .map(|row| Ok(row.try_get(0)?))
        .collect()
    }

    pub async fn group_lanes(&self, key: &str, page: Option<LanePage>) -> Result<Vec<LaneId>> {
        check_name(key, 256)?;
        let rows = match page {
            Some(page) => {
                check_limit(page.limit, 10_000)?;
                if let Some(after) = page.after {
                    self.rows("SELECT lane_id FROM tammarpg.group_members WHERE group_key=$1 AND lane_id>$2 ORDER BY lane_id LIMIT $3::integer",
                        &[&key, &after, &page.limit]).await?
                } else {
                    self.rows("SELECT lane_id FROM tammarpg.group_members WHERE group_key=$1 ORDER BY lane_id LIMIT $2::integer",
                        &[&key, &page.limit]).await?
                }
            }
            None => self.rows("SELECT lane_id FROM tammarpg.group_members WHERE group_key=$1 ORDER BY lane_id", &[&key]).await?,
        };
        rows.iter().map(|row| Ok(row.try_get(0)?)).collect()
    }
}
