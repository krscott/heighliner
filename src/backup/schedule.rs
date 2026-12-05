//! When a Backup is next due, from its schedule, a systemd calendar event,
//! which `systemd-analyze calendar` reads.

use tokio::process::Command;

use crate::hlc::Timestamp;

/// When the calendar event `schedule` next elapses after `after`, if it
/// ever does.
pub async fn next_after(schedule: &str, after: Timestamp) -> Result<Option<Timestamp>, String> {
    let output = Command::new("systemd-analyze")
        .arg("calendar")
        .arg("--iterations=1")
        .arg(format!(
            "--base-time=@{}.{:03}",
            after.as_millis() / 1000,
            after.as_millis() % 1000
        ))
        .arg("--")
        .arg(schedule)
        .output()
        .await
        .map_err(|error| format!("can't run systemd-analyze: {error}"))?;
    if !output.status.success() {
        let error = String::from_utf8_lossy(&output.stderr);
        return Err(format!(
            "schedule {schedule:?} isn't a systemd calendar event: {}",
            error.trim()
        ));
    }
    let output = String::from_utf8_lossy(&output.stdout);
    if output
        .lines()
        .any(|line| line.trim() == "Next elapse: never")
    {
        return Ok(None);
    }
    next_elapse(&output).map(Some).ok_or_else(|| {
        format!("can't read systemd-analyze's answer for schedule {schedule:?}: {output}")
    })
}

/// The next elapse in `systemd-analyze calendar`'s output. It gives it in
/// UTC on its own line unless local time is UTC already, whatever the zone
/// is called there, such as GMT. It gives whole seconds, dropping any
/// fraction, so the event is taken to elapse at the end of its second.
fn next_elapse(output: &str) -> Option<Timestamp> {
    let field = |name: &str| {
        output
            .lines()
            .find_map(|line| line.trim().strip_prefix(name))
            .map(str::trim)
    };
    let utc = field("(in UTC):").or_else(|| field("Next elapse:"))?;
    // Such as "Wed 2023-11-15 06:00:00 UTC".
    let mut words = utc.split_whitespace();
    let (_weekday, date, time) = (words.next()?, words.next()?, words.next()?);
    let numbers = |text: &str, separator| -> Option<Vec<u64>> {
        text.split(separator)
            .map(|part| part.parse().ok())
            .collect()
    };
    let (date, time) = (numbers(date, '-')?, numbers(time, ':')?);
    let [year, month, day]: [u64; 3] = date.try_into().ok()?;
    let [hour, minute, second]: [u64; 3] = time.try_into().ok()?;
    let secs = days_since_epoch(year, month, day)? * 86_400 + hour * 3600 + minute * 60 + second;
    Some(Timestamp::from_millis(secs * 1000 + 999))
}

/// Howard Hinnant's days-from-civil algorithm, for dates from 1970 on.
fn days_since_epoch(year: u64, month: u64, day: u64) -> Option<u64> {
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || year < 1970 {
        return None;
    }
    let year = if month <= 2 { year - 1 } else { year };
    let era = year / 400;
    let yoe = year % 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    (era * 146_097 + doe).checked_sub(719_468)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_next_elapse_is_read_in_utc() {
        let local = "  Original form: daily
Normalized form: *-*-* 00:00:00
    Next elapse: Wed 2023-11-15 00:00:00 CST
       (in UTC): Wed 2023-11-15 06:00:00 UTC
       From now: 3 years 0 months ago
";
        let at = next_elapse(local).unwrap();
        assert_eq!(at.to_string(), "2023-11-15T06:00:00Z");
        let utc = "  Original form: Mon *-*-* 03:00
Normalized form: Mon *-*-* 03:00:00
    Next elapse: Mon 2023-11-20 03:00:00 UTC
       From now: 3 years 0 months ago
";
        assert_eq!(
            next_elapse(utc).unwrap().to_string(),
            "2023-11-20T03:00:00Z"
        );
        let gmt = "    Next elapse: Mon 2023-11-20 03:00:00 GMT\n";
        assert_eq!(
            next_elapse(gmt).unwrap().to_string(),
            "2023-11-20T03:00:00Z"
        );
        assert_eq!(next_elapse("Next elapse: never"), None);
    }

    #[tokio::test]
    async fn systemd_reads_the_schedule() {
        // 2023-11-14T22:13:20Z.
        let after = Timestamp::from_millis(1_700_000_000_000);
        let next = next_after("*-*-* 00:00:00 UTC", after).await.unwrap();
        assert_eq!(next.unwrap().to_string(), "2023-11-15T00:00:00Z");
        let next = next_after("*:0/15", after).await.unwrap();
        assert_eq!(next.unwrap().to_string(), "2023-11-14T22:15:00Z");
        // An event within the second it last ran in isn't due again.
        let later = Timestamp::from_millis(1_700_000_000_600);
        let next = next_after("*:*:20.5", later).await.unwrap();
        assert_eq!(next.unwrap().to_string(), "2023-11-14T22:14:20Z");
        // Nor is one due before it elapses within its second.
        let earlier = Timestamp::from_millis(1_700_000_000_100);
        let next = next_after("*:*:20.5", earlier).await.unwrap();
        assert_eq!(next, Some(Timestamp::from_millis(1_700_000_000_999)));
        let past = next_after("2020-01-01 00:00:00 UTC", after).await;
        assert_eq!(past, Ok(None));
        assert!(next_after("nightly", after).await.is_err());
    }

    #[test]
    fn dates_count_from_the_epoch() {
        assert_eq!(days_since_epoch(1970, 1, 1), Some(0));
        assert_eq!(days_since_epoch(2000, 3, 1), Some(11_017));
        assert_eq!(days_since_epoch(2024, 2, 29), Some(19_782));
        assert_eq!(days_since_epoch(2024, 13, 1), None);
    }
}
