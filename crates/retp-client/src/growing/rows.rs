//! Rows of a file into parts of a growing data object: what a writer sends.
//!
//! GrowingObject (6) does not care what a part is: a uid and the bytes of the
//! part in the session's format (§11.1, `ObjectPart`, §23.34.6). So the first
//! path here is the generic one, **the part's XML as given** with its uid
//! ([`PartsFrom::Xml`]); a convenience builds the XML of a WITSML 2.1
//! `TrajectoryStation` from a row of numbers ([`PartsFrom::TrajectoryStation`]),
//! the common case of a survey written station by station.
//!
//! The index of a part comes from the data, never from a counter: a station's
//! measured depth is the row's own `md`, and a station without a uid takes one
//! derived from it ([`uid_from_md`]), so that a row sent twice is the same
//! part, and a second `PutParts` of it an update, not a duplicate (§11.2.1.6
//! point 1.b: `PutParts` is an upsert). A part given as XML has no index here
//! unless the row says it: its index is the store's to read, by the part's
//! type - this crate does not guess it from an element's name.
//!
//! Everything here is a pure function of the text: no clock is read unless no
//! creation time is given, no file is opened.

use retp_types::datatypes::object::ObjectPart;
use serde_json::Value;

use crate::{Clock, SystemClock};

/// The XML namespace of WITSML 2.x (the `targetNamespace` of the WITSML 2.1
/// XSD, `Trajectory.xsd`).
pub const WITSML2_NAMESPACE: &str = "http://www.energistics.org/energyml/data/witsmlv2";
/// The XML namespace of the Energistics common schemas 2.x (`eml`).
pub const COMMON2_NAMESPACE: &str = "http://www.energistics.org/energyml/data/commonv2";

/// One part ready to send: its uid, its index when the data gave one, its
/// bytes.
#[derive(Debug, Clone, PartialEq)]
pub struct NewPart {
    /// The part's uid, unique within its growing data object (§23.34.6).
    pub uid: String,
    /// Its index - a station's measured depth - when the row gave one; what
    /// a journal records and a checker reads back.
    pub index: Option<f64>,
    /// The part in the session's format.
    pub data: Vec<u8>,
}

impl NewPart {
    /// As the wire carries it.
    pub fn object_part(&self) -> ObjectPart {
        ObjectPart {
            uid: self.uid.clone(),
            data: self.data.clone(),
        }
    }
}

/// How a row becomes a part.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum PartsFrom {
    /// The row carries the part's XML (`{"uid": ..., "xml": ..., "index":
    /// ...}` in JSON Lines, or a line of XML whose root element has a `uid`
    /// attribute): sent as given, whatever the part's type.
    Xml,
    /// The row carries the numbers of a WITSML 2.1 `TrajectoryStation`
    /// (`md`, `incl`, `azi`, optionally `uid`), and its XML is built here.
    TrajectoryStation(StationUnits),
}

/// How the rows are written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RowFormat {
    /// One JSON object per line - or, with [`PartsFrom::Xml`], one line of
    /// XML.
    JsonLines,
    /// Comma (or semicolon, or tab) separated values, the first line naming
    /// the columns. Numbers only: [`PartsFrom::TrajectoryStation`].
    Csv,
}

/// The units and kind of the stations built from rows. One unit for every
/// station: ETP v1.2 §12.2.2 row 18.1.a, all the parts of a growing data
/// object have the same index unit and vertical datum, and they match the
/// header (row 18.1.b) - which the store checks, against the header it holds.
#[derive(Debug, Clone, PartialEq)]
pub struct StationUnits {
    /// The unit of the measured depth (`m`, `ft`): an `eml:LengthUomExt`.
    pub md_uom: String,
    /// The unit of the angles (`dega`, `rad`): an `eml:PlaneAngleUom`.
    pub angle_uom: String,
    /// `TypeTrajStation`, required by the XSD (`witsml:TrajStationType`).
    pub station_type: String,
}

impl Default for StationUnits {
    /// Metres, degrees, and `MD INCL and AZI` - a station measured by its
    /// depth, inclination and azimuth.
    fn default() -> Self {
        StationUnits {
            md_uom: "m".into(),
            angle_uom: "dega".into(),
            station_type: "MD INCL and AZI".into(),
        }
    }
}

/// The numbers of one trajectory station.
#[derive(Debug, Clone, PartialEq)]
pub struct Station {
    /// Its uid; [`uid_from_md`] when none is given.
    pub uid: Option<String>,
    /// Its measured depth - the index of the part.
    pub md: f64,
    /// Its inclination.
    pub incl: Option<f64>,
    /// Its azimuth.
    pub azi: Option<f64>,
}

/// Why a row is not a part. Said with the line it was on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowError {
    /// The line, from 1.
    pub line: u64,
    /// What is wrong with it.
    pub message: String,
}

impl std::fmt::Display for RowError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "line {}: {}", self.line, self.message)
    }
}

impl std::error::Error for RowError {}

/// The uid of a part derived from its measured depth: `md-` and the number
/// as Rust writes it (`md-1234.5`, `md-100`). The same depth gives the same
/// uid, so a station sent again replaces itself.
pub fn uid_from_md(md: f64) -> String {
    format!("md-{md}")
}

/// A uid an `eml:String64` holds: not empty, at most 64 characters.
fn checked_uid(uid: &str) -> Result<(), String> {
    if uid.trim().is_empty() {
        return Err("the part's uid is empty".into());
    }
    if uid.chars().count() > 64 {
        return Err(format!(
            "the part's uid `{uid}` is longer than the 64 characters of an eml:String64"
        ));
    }
    Ok(())
}

/// Text as an XML attribute or element value holds it.
fn escaped(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            other => out.push(other),
        }
    }
    out
}

/// The XML of a WITSML 2.1 `TrajectoryStation`, and the part that carries
/// it, `created` (UTC microseconds) its `Creation` and `LastUpdate`.
///
/// The elements are those the XSD requires, in its order: `eml:Creation`,
/// `eml:LastUpdate` (`eml:AbstractGrowingObjectPart`), `eml:Md`
/// (`eml:AbstractMdGrowingPart`), `TypeTrajStation` (required by
/// `witsml:TrajectoryStation`), then `Incl` and `Azi` when given. A depth
/// that is not a finite number is refused, as is a uid an `eml:String64`
/// does not hold.
pub fn station_part(station: &Station, units: &StationUnits, created: i64) -> Result<NewPart, String> {
    if !station.md.is_finite() {
        return Err(format!("the measured depth {} is not a number", station.md));
    }
    for (name, value) in [("incl", station.incl), ("azi", station.azi)] {
        if let Some(value) = value
            && !value.is_finite()
        {
            return Err(format!("{name} {value} is not a number"));
        }
    }
    let uid = station.uid.clone().unwrap_or_else(|| uid_from_md(station.md));
    checked_uid(&uid)?;
    let time = crate::rest::iso(created);
    let mut xml = format!(
        "<TrajectoryStation xmlns=\"{WITSML2_NAMESPACE}\" xmlns:eml=\"{COMMON2_NAMESPACE}\" uid=\"{}\">\
<eml:Creation>{time}</eml:Creation><eml:LastUpdate>{time}</eml:LastUpdate>\
<eml:Md><eml:MeasuredDepth uom=\"{}\">{}</eml:MeasuredDepth></eml:Md>\
<TypeTrajStation>{}</TypeTrajStation>",
        escaped(&uid),
        escaped(&units.md_uom),
        station.md,
        escaped(&units.station_type),
    );
    if let Some(incl) = station.incl {
        xml.push_str(&format!(
            "<Incl uom=\"{}\">{incl}</Incl>",
            escaped(&units.angle_uom)
        ));
    }
    if let Some(azi) = station.azi {
        xml.push_str(&format!("<Azi uom=\"{}\">{azi}</Azi>", escaped(&units.angle_uom)));
    }
    xml.push_str("</TrajectoryStation>");
    Ok(NewPart {
        uid,
        index: Some(station.md),
        data: xml.into_bytes(),
    })
}

/// The `uid` attribute of the root element of a part's XML: every growing
/// object part has one (`eml:AbstractGrowingObjectPart`, `use="required"`).
/// `None` when the root element has none.
pub fn root_uid(xml: &str) -> Option<String> {
    let mut rest = xml;
    // Past the prolog, comments and processing instructions.
    let tag = loop {
        let start = rest.find('<')?;
        rest = &rest[start..];
        if rest.starts_with("<?") {
            rest = &rest[rest.find("?>")? + 2..];
        } else if rest.starts_with("<!--") {
            rest = &rest[rest.find("-->")? + 3..];
        } else if rest.starts_with("<!") {
            rest = &rest[rest.find('>')? + 1..];
        } else {
            break &rest[..rest.find('>')?];
        }
    };
    let mut from = 0;
    while let Some(at) = tag[from..].find("uid") {
        let at = from + at;
        let before = tag[..at].chars().next_back();
        let after = tag[at + 3..].trim_start();
        if before.is_some_and(char::is_whitespace)
            && let Some(value) = after.strip_prefix('=')
        {
            let value = value.trim_start();
            let quote = value.chars().next()?;
            if quote == '"' || quote == '\'' {
                let value = &value[1..];
                return Some(value[..value.find(quote)?].to_string());
            }
            return None;
        }
        from = at + 3;
    }
    None
}

/// The names a column or a key may go by, lower case.
const MD: &[&str] = &["md", "measureddepth", "measured_depth", "depth"];
const INCL: &[&str] = &["incl", "inclination", "inc"];
const AZI: &[&str] = &["azi", "azimuth", "az"];
const UID: &[&str] = &["uid", "id"];
const XML: &[&str] = &["xml", "part", "data"];
const INDEX: &[&str] = &["index"];

/// Rows into parts, one line at a time - a file read whole, standard input,
/// or a file followed as it grows. The parser keeps what a line needs from
/// the ones before it: the header of a CSV file, the line number.
#[derive(Debug, Clone)]
pub struct RowParser {
    from: PartsFrom,
    format: RowFormat,
    created: Option<i64>,
    header: Option<Vec<String>>,
    separator: char,
    line: u64,
}

impl RowParser {
    /// A parser of rows written as `format`, into parts as `from` says.
    pub fn new(from: PartsFrom, format: RowFormat) -> Self {
        RowParser {
            from,
            format,
            created: None,
            header: None,
            separator: ',',
            line: 0,
        }
    }

    /// The `Creation` of every station built (UTC microseconds): a fixed
    /// time makes the same rows the same bytes. The time of the call
    /// otherwise.
    pub fn created_at(mut self, micros: i64) -> Self {
        self.created = Some(micros);
        self
    }

    /// The line number of the last line given, from 1.
    pub fn line(&self) -> u64 {
        self.line
    }

    /// One line, without its end: a part, or `None` for a line that holds
    /// none (empty, a `#` comment, the header of a CSV file), or why the line
    /// is not a part.
    pub fn parse(&mut self, line: &str) -> Result<Option<NewPart>, RowError> {
        self.line += 1;
        let at = self.line;
        let text = line.trim_end_matches(['\r', '\n']).trim();
        if text.is_empty() || text.starts_with('#') {
            return Ok(None);
        }
        let said = |message: String| RowError { line: at, message };
        match (&self.from, self.format) {
            (PartsFrom::Xml, RowFormat::Csv) => Err(said(
                "a CSV row carries no part XML: give JSON Lines with `uid` and `xml`, or build trajectory stations from the columns".into(),
            )),
            (PartsFrom::Xml, RowFormat::JsonLines) => {
                if text.starts_with('<') {
                    let uid = root_uid(text).ok_or_else(|| {
                        said("the part's root element has no `uid` attribute, which every growing object part has".into())
                    })?;
                    checked_uid(&uid).map_err(said)?;
                    return Ok(Some(NewPart {
                        uid,
                        index: None,
                        data: text.as_bytes().to_vec(),
                    }));
                }
                let row = json_row(text).map_err(said)?;
                let xml = text_of(&row, XML)
                    .ok_or_else(|| said("no `xml`: the part's XML is what this row must carry".into()))?;
                let uid = match text_of(&row, UID) {
                    Some(uid) => uid,
                    None => root_uid(&xml)
                        .ok_or_else(|| said("no `uid`, and the part's root element has none".into()))?,
                };
                checked_uid(&uid).map_err(said)?;
                let index = number_of(&row, INDEX).map_err(said)?;
                Ok(Some(NewPart {
                    uid,
                    index,
                    data: xml.into_bytes(),
                }))
            }
            (PartsFrom::TrajectoryStation(units), RowFormat::JsonLines) => {
                let row = json_row(text).map_err(said)?;
                let station = Station {
                    uid: text_of(&row, UID),
                    md: number_of(&row, MD)
                        .map_err(said)?
                        .ok_or_else(|| said("no `md`: a station's index is its measured depth".into()))?,
                    incl: number_of(&row, INCL).map_err(said)?,
                    azi: number_of(&row, AZI).map_err(said)?,
                };
                let created = self.created.unwrap_or_else(|| SystemClock.now());
                station_part(&station, units, created).map(Some).map_err(said)
            }
            (PartsFrom::TrajectoryStation(units), RowFormat::Csv) => {
                if self.header.is_none() {
                    self.separator = if text.contains('\t') {
                        '\t'
                    } else if text.contains(';') && !text.contains(',') {
                        ';'
                    } else {
                        ','
                    };
                    let names: Vec<String> = text
                        .split(self.separator)
                        .map(|name| name.trim().trim_matches('"').to_lowercase())
                        .collect();
                    if !names.iter().any(|n| MD.contains(&n.as_str())) {
                        return Err(said(format!(
                            "the first line names no `md` column ({}): it must be the header, a station's index is its measured depth",
                            names.join(", ")
                        )));
                    }
                    self.header = Some(names);
                    return Ok(None);
                }
                let header = self.header.clone().unwrap_or_default();
                let cells: Vec<&str> = text
                    .split(self.separator)
                    .map(|cell| cell.trim().trim_matches('"'))
                    .collect();
                if cells.len() != header.len() {
                    return Err(said(format!(
                        "{} values where the header names {} columns",
                        cells.len(),
                        header.len()
                    )));
                }
                let cell = |names: &[&str]| -> Option<String> {
                    header
                        .iter()
                        .position(|h| names.contains(&h.as_str()))
                        .map(|i| cells[i].to_string())
                        .filter(|v| !v.is_empty())
                };
                let number = |names: &[&str], what: &str| -> Result<Option<f64>, RowError> {
                    cell(names)
                        .map(|v| {
                            v.parse::<f64>()
                                .map_err(|_| said(format!("{what} `{v}` is not a number")))
                        })
                        .transpose()
                };
                let station = Station {
                    uid: cell(UID),
                    md: number(MD, "md")?
                        .ok_or_else(|| said("no measured depth on this row".into()))?,
                    incl: number(INCL, "incl")?,
                    azi: number(AZI, "azi")?,
                };
                let created = self.created.unwrap_or_else(|| SystemClock.now());
                station_part(&station, units, created).map(Some).map_err(said)
            }
        }
    }
}

/// A line of JSON Lines: an object.
fn json_row(text: &str) -> Result<serde_json::Map<String, Value>, String> {
    match serde_json::from_str::<Value>(text) {
        Ok(Value::Object(map)) => Ok(map),
        Ok(_) => Err("a JSON Lines row is an object".into()),
        Err(why) => Err(format!("not JSON: {why}")),
    }
}

/// The value of the first key of `names` the row has, any case.
fn value_of<'a>(row: &'a serde_json::Map<String, Value>, names: &[&str]) -> Option<&'a Value> {
    row.iter()
        .find(|(key, _)| names.contains(&key.to_lowercase().as_str()))
        .map(|(_, value)| value)
}

fn text_of(row: &serde_json::Map<String, Value>, names: &[&str]) -> Option<String> {
    match value_of(row, names)? {
        Value::String(text) => Some(text.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn number_of(row: &serde_json::Map<String, Value>, names: &[&str]) -> Result<Option<f64>, String> {
    match value_of(row, names) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => n
            .as_f64()
            .map(Some)
            .ok_or_else(|| format!("`{n}` is not a number this reads")),
        Some(Value::String(text)) => text
            .trim()
            .parse::<f64>()
            .map(Some)
            .map_err(|_| format!("`{text}` is not a number")),
        Some(other) => Err(format!("`{other}` is not a number")),
    }
}

/// FNV-1a over the bytes, 64 bits, in hexadecimal: what a journal records
/// of a part's data, to tell two versions apart without keeping them.
pub fn fingerprint(data: &[u8]) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in data {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}
