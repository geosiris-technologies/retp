//! The checks of GrowingObject (6): a growing data object written, its
//! parts read back, read by range, replaced and deleted - in the suite's own
//! dataspace, and only with `--write`.
//!
//! The object is a WITSML 2.1 `WellboreGeometry`, whose parts are
//! `WellboreGeometrySection`s: **range parts**, each an `MdInterval`
//! (`eml:AbstractMdIntervalGrowingPart` in the XSD), so that
//! `includeOverlappingIntervals` has something to decide. The parts are the
//! specification's own example (ETP v1.2 §11.2.2.1.1, p. 242): 1,000-2,000,
//! 2,000-3,000 and 3,000-4,000 ft, asked over 1,500-3,500 ft. The parts
//! expected back are computed from the intervals the check wrote, by the
//! logic of §11.2.2.1.2 (p. 242-243) - never read from the server's answer.
//!
//! A `WellboreGeometry` names its `Wellbore`, which names its `Well`: the
//! two are written first, through Store (4), and deleted last. A growing
//! data object is deleted by Store (4) only (§11.2.2 row 6.c.i, p. 239): the
//! checks need both protocols, or write nothing.
//!
//! Everything here needs only ETP messages: the documents are written out
//! by hand, and what comes back is judged on the uids the suite gave.

use energyml_core::identifiers::EtpUri;
use retp_client::growing::{
    delete_parts, get_growing_headers, get_parts, get_parts_by_range, md_interval, parts_metadata,
    put_growing_headers, put_parts, replace_parts_by_range, update_denied,
};
use retp_client::{get_data_objects, put_data_objects};
use retp_types::datatypes::ErrorInfo;
use retp_types::datatypes::channel_data::{ChannelIndexKind, IndexDirection};
use retp_types::datatypes::object::{DataObject, ObjectPart, Resource};

use crate::checks::{delete_ours, failed, listing, not_applicable, note_kept, store_made, timed};
use crate::samples;
use crate::{Finding, Report, Seen, Session, Verdict};

/// The format everything is written and read in: the one every store
/// supports (§5.3.1).
const FORMAT: &str = "xml";
/// The unit of the index, as the header declares it.
const UOM: &str = "ft";
/// The range parts of §11.2.2.1.1 (p. 242): uid, top, base, in feet.
const SECTIONS: [(&str, f64, f64); 3] = [
    ("s1", 1000.0, 2000.0),
    ("s2", 2000.0, 3000.0),
    ("s3", 3000.0, 4000.0),
];
/// The request interval of the same example.
const REQUEST: (f64, f64) = (1500.0, 3500.0);
/// The types the checks write.
const TYPES: [&str; 3] = ["witsml21.Well", "witsml21.Wellbore", "witsml21.WellboreGeometry"];

const NS: &str = "xmlns:witsml=\"http://www.energistics.org/energyml/data/witsmlv2\" xmlns:eml=\"http://www.energistics.org/energyml/data/commonv2\"";

/// Whether a range part `[top, base]` is affected by a request over
/// `[start, end]`, both ends included - ETP v1.2 §11.2.2.1.2 (p. 242-243),
/// the two formulas as the specification writes them.
pub fn within(top: f64, base: f64, start: f64, end: f64, include_overlapping_intervals: bool) -> bool {
    if include_overlapping_intervals {
        (top >= start && top <= end) || (base >= start && base <= end) || (top <= start && base >= end)
    } else {
        top >= start && top <= end && base >= start && base <= end
    }
}

fn finding(
    id: &'static str,
    section: &'static str,
    rule: &'static str,
    verdict: Verdict,
    said: impl Into<String>,
) -> Finding {
    Finding::new(id, section, rule, Some(6), verdict, said)
}

fn citation(title: &str) -> String {
    format!(
        "<eml:Citation><eml:Title>{title}</eml:Title><eml:Originator>retp-conformance</eml:Originator>\
<eml:Creation>2026-12-16T00:00:00Z</eml:Creation><eml:Format>retp-conformance</eml:Format></eml:Citation>"
    )
}

fn dor(uuid: &str, qualified_type: &str, title: &str) -> String {
    format!(
        "<eml:Uuid>{uuid}</eml:Uuid><eml:QualifiedType>{qualified_type}</eml:QualifiedType><eml:Title>{title}</eml:Title>"
    )
}

/// One `WellboreGeometrySection`: its uid and its `MdInterval`. Standalone
/// (a part sent by GrowingObject), it declares its namespaces; inside its
/// object, it takes the object's.
fn section_xml(uid: &str, top: f64, base: f64, uom: &str, standalone: bool) -> String {
    let ns = if standalone {
        format!(" {NS}")
    } else {
        String::new()
    };
    format!(
        "<witsml:WellboreGeometrySection{ns} uid=\"{uid}\"><eml:Creation>2026-12-16T00:00:00Z</eml:Creation>\
<eml:LastUpdate>2026-12-16T00:00:00Z</eml:LastUpdate><eml:MdInterval><eml:MdMin>{top}</eml:MdMin>\
<eml:MdMax>{base}</eml:MdMax><eml:Uom>{uom}</eml:Uom></eml:MdInterval>\
<witsml:TypeHoleCasing>open hole</witsml:TypeHoleCasing></witsml:WellboreGeometrySection>"
    )
}

/// A part as GrowingObject sends it.
fn part(uid: &str, top: f64, base: f64, uom: &str) -> ObjectPart {
    ObjectPart {
        uid: uid.to_string(),
        data: section_xml(uid, top, base, uom, true).into_bytes(),
    }
}

/// A `WellboreGeometry` indexed by measured depth in feet, increasing (the
/// direction §23.33.6 requires of parts), with `sections` inside it.
fn geometry_xml(uuid: &str, wellbore: &str, sections: &[String]) -> String {
    format!(
        "<witsml:WellboreGeometry {NS} uuid=\"{uuid}\" schemaVersion=\"2.1\">{}\
<eml:ActiveStatus>inactive</eml:ActiveStatus><eml:Index><eml:IndexKind>measured depth</eml:IndexKind>\
<eml:Uom>{UOM}</eml:Uom><eml:Direction>increasing</eml:Direction></eml:Index>{}\
<witsml:Wellbore>{}</witsml:Wellbore></witsml:WellboreGeometry>",
        citation("retp-conformance wellbore geometry"),
        sections.concat(),
        dor(wellbore, "witsml21.Wellbore", "retp-conformance wellbore"),
    )
}

fn object(uri: &str, xml: String) -> DataObject {
    DataObject {
        resource: Resource {
            uri: uri.to_string(),
            name: "retp-conformance".into(),
            ..Default::default()
        },
        format: FORMAT.into(),
        blob_id: None,
        data: xml.into_bytes(),
    }
}

/// The uid attribute of a part, as it appears in a document.
fn uid_in(data: &[u8], uid: &str) -> bool {
    String::from_utf8_lossy(data).contains(&format!("uid=\"{uid}\""))
}

fn said(error: &ErrorInfo) -> String {
    format!("{} ({})", error.message, error.code)
}

/// The uids of [`SECTIONS`] a request over [`REQUEST`] affects.
fn expected(include_overlapping_intervals: bool) -> Vec<String> {
    SECTIONS
        .iter()
        .filter(|(_, top, base)| within(*top, *base, REQUEST.0, REQUEST.1, include_overlapping_intervals))
        .map(|(uid, _, _)| uid.to_string())
        .collect()
}

/// The checks of GrowingObject, in `space`, a dataspace the suite may write
/// in. `agreed` is the session's data object types.
pub fn run<K: Session>(client: &mut K, seen: &mut Seen, report: &mut Report, space: &str, agreed: &[String]) {
    let negotiated = client.session();
    let has = |protocol: i32| negotiated.protocols.contains_key(&protocol);
    if !has(6) {
        report.findings.push(not_applicable("growing.*", "§11", Some(6)));
        return;
    }
    if !has(4) {
        report.findings.push(finding(
            "growing.*",
            "§11.2.2 row 6.c.i",
            "A growing data object is deleted by Store (4) only",
            Verdict::NotChecked,
            "Store (4) was not agreed: the suite could not delete a growing data object it wrote, so it writes none",
        ));
        return;
    }
    let missing: Vec<&str> = TYPES
        .into_iter()
        .filter(|t| !samples::announced(t, agreed))
        .collect();
    if !missing.is_empty() {
        report.findings.push(finding(
            "growing.*",
            "§11.2.2 row 1.4.d",
            "An endpoint only sends the URI of a data object of a type the session agreed",
            Verdict::NotChecked,
            format!("the session did not agree {missing:?}, which these checks write"),
        ));
        return;
    }
    let discovery = has(3);
    let before = if discovery {
        listing(client, seen, space).unwrap_or_default()
    } else {
        Vec::new()
    };

    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
        .unwrap_or(0);
    let id = |n: u64| {
        format!(
            "{}-{:012x}",
            samples::PREFIX,
            (stamp + 0x1000 + n) & 0xffff_ffff_ffff
        )
    };
    let (well, wellbore, by_header, by_store) = (id(0), id(1), id(2), id(3));
    let path = EtpUri::parse(space).ok().and_then(|parsed| parsed.dataspace);
    let uri = |qualified_type: &str, uuid: &str| EtpUri::object(path.as_deref(), qualified_type, uuid);
    let (well_uri, wellbore_uri) = (uri("witsml21.Well", &well), uri("witsml21.Wellbore", &wellbore));
    let (header_uri, store_uri) = (
        uri("witsml21.WellboreGeometry", &by_header),
        uri("witsml21.WellboreGeometry", &by_store),
    );
    // What the suite wrote, in the order it deletes it: the geometries, the
    // wellbore, the well.
    let mut written: Vec<String> = Vec::new();

    // --- The well and the wellbore a geometry names, through Store (4) ------
    let well_xml = format!(
        "<witsml:Well {NS} uuid=\"{well}\" schemaVersion=\"2.1\">{}<eml:ActiveStatus>inactive</eml:ActiveStatus></witsml:Well>",
        citation("retp-conformance well")
    );
    let wellbore_xml = format!(
        "<witsml:Wellbore {NS} uuid=\"{wellbore}\" schemaVersion=\"2.1\">{}<eml:ActiveStatus>inactive</eml:ActiveStatus>\
<witsml:Well>{}</witsml:Well></witsml:Wellbore>",
        citation("retp-conformance wellbore"),
        dor(&well, "witsml21.Well", "retp-conformance well")
    );
    let mut setup = Ok(());
    for (uri, xml) in [(&well_uri, well_xml), (&wellbore_uri, wellbore_xml)] {
        let put = timed(seen, "PutDataObjects", || {
            put_data_objects(client, &[object(uri, xml)], false)
        });
        match put.as_ref().map(|answers| answers.get(uri.as_str())) {
            Ok(Some(Ok(_))) => written.insert(0, uri.clone()),
            Ok(Some(Err(why))) => {
                setup = Err(format!("{uri}: refused: {}", said(why)));
                break;
            }
            Ok(None) => {
                setup = Err(format!("{uri}: neither put nor refused"));
                break;
            }
            Err(why) => {
                setup = Err(format!("{uri}: not answered: {why}"));
                break;
            }
        }
    }
    if let Err(why) = setup {
        report.findings.push(finding(
            "growing.*",
            "§11.2.2 row 6",
            "The growing data object checks write a WellboreGeometry under a wellbore of their own",
            Verdict::NotChecked,
            format!("the well and wellbore it hangs from could not be written: {why}"),
        ));
        clean_up(client, seen, report, space, &before, discovery, &written);
        return;
    }

    // --- Through GrowingObject: a header, then its parts ----------------------
    if header_path(client, seen, report, &header_uri, &by_header, &wellbore) {
        written.insert(0, header_uri.clone());
    }

    // --- Through Store: a new object with its parts, then an update refused --
    if store_path(client, seen, report, &store_uri, &by_store, &wellbore) {
        written.insert(0, store_uri.clone());
    }

    clean_up(client, seen, report, space, &before, discovery, &written);
}

/// The object written by `PutGrowingDataObjectsHeader`, and every check of
/// its parts. Whether the object was written.
fn header_path<K: Session>(
    client: &mut K,
    seen: &mut Seen,
    report: &mut Report,
    uri: &str,
    uuid: &str,
    wellbore: &str,
) -> bool {
    let header = object(uri, geometry_xml(uuid, wellbore, &[]));
    let put = timed(seen, "PutGrowingDataObjectsHeader", || {
        put_growing_headers(client, std::slice::from_ref(&header))
    });
    let (created, verdict, what) = match put.as_ref().map(|answers| answers.get(uri)) {
        Ok(Some(Ok(()))) => (true, Verdict::Pass, format!("put {uri}")),
        Ok(Some(Err(why))) => (false, Verdict::Fail, format!("{uri}: refused: {}", said(why))),
        Ok(None) => (false, Verdict::Fail, format!("{uri}: neither put nor refused")),
        Err(why) => (false, Verdict::Fail, format!("not answered: {why}")),
    };
    report.findings.push(finding(
        "growing.header.put",
        "§11.2.1.5",
        "PutGrowingDataObjectsHeader adds a growing data object that does not exist yet, and answers for it by key",
        verdict,
        what,
    ));
    if !created {
        report.findings.push(finding(
            "growing.parts.*",
            "§11.2.1",
            "The checks of the parts need a growing data object",
            Verdict::NotChecked,
            "the header was not put",
        ));
        return false;
    }

    // PutParts, then GetParts.
    let parts: Vec<ObjectPart> = SECTIONS
        .iter()
        .map(|(uid, top, base)| part(uid, *top, *base, UOM))
        .collect();
    let put = timed(seen, "PutParts", || put_parts(client, uri, &parts, FORMAT));
    let refused: Vec<String> = match &put {
        Ok(answers) => SECTIONS
            .iter()
            .filter_map(|(uid, _, _)| match answers.get(*uid) {
                Some(Ok(())) => None,
                Some(Err(why)) => Some(format!("{uid}: {}", said(why))),
                None => Some(format!("{uid}: neither put nor refused")),
            })
            .collect(),
        Err(why) => vec![format!("not answered: {why}")],
    };
    report.findings.push(finding(
        "growing.parts.put",
        "§11.2.1.6",
        "PutParts adds each part and answers for it by key",
        if refused.is_empty() {
            Verdict::Pass
        } else {
            Verdict::Fail
        },
        if refused.is_empty() {
            format!("{} parts put into {uri}", SECTIONS.len())
        } else {
            refused.join("; ")
        },
    ));
    if !refused.is_empty() {
        report.findings.push(finding(
            "growing.parts.*",
            "§11.2.1",
            "The checks of the parts need the parts",
            Verdict::NotChecked,
            "the parts were not all put",
        ));
        return true;
    }
    let uids: Vec<String> = SECTIONS.iter().map(|(uid, _, _)| uid.to_string()).collect();
    report.findings.push(same_parts(
        client,
        seen,
        uri,
        &parts,
        "growing.parts.get",
        "§11.2.1.3",
        "GetParts returns each part asked for by uid, as it was put",
    ));

    // GetPartsMetadata: the index the parts are read by.
    let mut datum = String::new();
    report.findings.push(match timed(seen, "GetPartsMetadata", || {
        parts_metadata(client, &[uri.to_string()])
    }) {
        Ok(answers) => match answers.get(uri) {
            Some(Ok(info)) => {
                datum = info.index.depth_datum.clone();
                let index = &info.index;
                let fine = index.index_kind == ChannelIndexKind::MeasuredDepth
                    && index.direction == IndexDirection::Increasing
                    && index.uom == UOM;
                finding(
                    "growing.metadata",
                    "§11.2.1.1, §11.2.2 rows 12-13, §23.33.6",
                    "GetPartsMetadata gives the index of the parts: measured depth, increasing, in the unit of the header and the parts",
                    if fine { Verdict::Pass } else { Verdict::Fail },
                    format!(
                        "{uri}: indexKind {:?}, direction {:?}, uom `{}`{}",
                        index.index_kind,
                        index.direction,
                        index.uom,
                        if fine { String::new() } else { format!(" (expected MeasuredDepth, Increasing, `{UOM}`)") }
                    ),
                )
            }
            Some(Err(why)) => finding(
                "growing.metadata",
                "§11.2.1.1",
                "GetPartsMetadata answers for a growing data object",
                Verdict::Fail,
                format!("{uri}: refused: {}", said(why)),
            ),
            None => finding(
                "growing.metadata",
                "§11.2.1.1, §3.7.3",
                "Each key is answered",
                Verdict::Fail,
                format!("{uri}: neither answered nor refused"),
            ),
        },
        Err(why) => failed("growing.metadata", "§11.2.1.1", "The store MUST answer GetPartsMetadata", Some(6), why),
    });

    // The header alone, without its parts.
    report.findings.push(match timed(seen, "GetGrowingDataObjectsHeader", || {
        get_growing_headers(client, &[uri.to_string()], FORMAT)
    }) {
        Ok(answers) => match answers.get(uri) {
            Some(Ok(header)) => {
                let leaked: Vec<&String> = uids.iter().filter(|uid| uid_in(&header.data, uid)).collect();
                finding(
                    "growing.header.get",
                    "§11.2.1.2, §11.1.2",
                    "GetGrowingDataObjectsHeader returns the header: « Get header messages do NOT return parts »",
                    if leaked.is_empty() { Verdict::Pass } else { Verdict::Fail },
                    if leaked.is_empty() {
                        format!("{uri}: {} bytes, no part", header.data.len())
                    } else {
                        format!("{uri}: the header carries parts {leaked:?}")
                    },
                )
            }
            Some(Err(why)) => finding(
                "growing.header.get",
                "§11.2.1.2",
                "GetGrowingDataObjectsHeader answers for a growing data object",
                Verdict::Fail,
                format!("{uri}: refused: {}", said(why)),
            ),
            None => finding(
                "growing.header.get",
                "§11.2.1.2, §3.7.3",
                "Each key is answered",
                Verdict::Fail,
                format!("{uri}: neither answered nor refused"),
            ),
        },
        Err(why) => failed(
            "growing.header.get",
            "§11.2.1.2",
            "The store MUST answer GetGrowingDataObjectsHeader",
            Some(6),
            why,
        ),
    });

    // The whole object through Store: header and parts.
    report.findings.push(match timed(seen, "GetDataObjects", || {
        get_data_objects(client, &[uri.to_string()], FORMAT)
    }) {
        Ok(answers) => match answers.get(uri) {
            Some(Ok(whole)) => {
                let absent: Vec<&String> = uids.iter().filter(|uid| !uid_in(&whole.data, uid)).collect();
                finding(
                    "growing.store.compose",
                    "§11.2.2 row 6.1.b",
                    "GetDataObjects returns a growing data object with its parts, those put by PutParts included",
                    if absent.is_empty() { Verdict::Pass } else { Verdict::Fail },
                    if absent.is_empty() {
                        format!("{uri}: the object carries its {} parts", uids.len())
                    } else {
                        format!("{uri}: the object lacks parts {absent:?}")
                    },
                )
            }
            Some(Err(why)) => finding(
                "growing.store.compose",
                "§11.2.2 row 6.1.b",
                "GetDataObjects returns a growing data object",
                Verdict::Fail,
                format!("{uri}: refused: {}", said(why)),
            ),
            None => finding(
                "growing.store.compose",
                "§9.3.1, §3.7.3",
                "Each key is answered",
                Verdict::Fail,
                format!("{uri}: neither answered nor refused"),
            ),
        },
        Err(why) => failed("growing.store.compose", "§9.3.1", "The store MUST answer GetDataObjects", Some(4), why),
    });

    // GetPartsByRange, with and without the overlapping parts.
    let interval = md_interval(REQUEST.0, REQUEST.1, UOM, &datum);
    let mut wrong = Vec::new();
    for include in [true, false] {
        let want = expected(include);
        match timed(seen, "GetPartsByRange", || {
            get_parts_by_range(client, uri, &interval, include, FORMAT)
        }) {
            Ok(list) => {
                let mut got: Vec<String> = list.items.iter().map(|p| p.uid.clone()).collect();
                got.sort();
                if let Some(why) = &list.ended_by {
                    wrong.push(format!(
                        "includeOverlappingIntervals {include}: ended by {}",
                        said(why)
                    ));
                } else if got != want {
                    wrong.push(format!(
                        "includeOverlappingIntervals {include}: {got:?}, where the parts written make it {want:?}"
                    ));
                }
            }
            Err(why) => wrong.push(format!(
                "includeOverlappingIntervals {include}: not answered: {why}"
            )),
        }
    }
    report.findings.push(finding(
        "growing.range.overlap",
        "§11.2.1.4, §11.2.2.1.1-2",
        "GetPartsByRange affects a range part that overlaps the interval when includeOverlappingIntervals is set, and only a part wholly inside it otherwise",
        if wrong.is_empty() { Verdict::Pass } else { Verdict::Fail },
        if wrong.is_empty() {
            format!(
                "{} {}-{} {UOM}: {:?} with includeOverlappingIntervals, {:?} without",
                uri,
                REQUEST.0,
                REQUEST.1,
                expected(true),
                expected(false)
            )
        } else {
            wrong.join("; ")
        },
    ));

    // A part in another unit than the header and the other parts.
    let other_unit = part("s4", 4000.0, 5000.0, "m");
    report.findings.push(match timed(seen, "PutParts", || {
        put_parts(client, uri, std::slice::from_ref(&other_unit), FORMAT)
    }) {
        Ok(answers) => match answers.get("s4") {
            Some(Err(why)) => finding(
                "growing.index.inconsistent",
                "§11.2.2 row 13.1.a, 13.3.c",
                "All parts have the index unit of the header; a store MUST reject inconsistent index metadata",
                Verdict::Pass,
                format!("a part in m among parts in {UOM}: refused, {}", said(why)),
            ),
            Some(Ok(())) => {
                // Taken: take it out again, so that the next checks read what
                // they wrote.
                let _ = timed(seen, "DeleteParts", || delete_parts(client, uri, &["s4".to_string()]));
                finding(
                    "growing.index.inconsistent",
                    "§11.2.2 row 13.1.a, 13.3.c",
                    "All parts have the index unit of the header; a store MUST reject inconsistent index metadata",
                    Verdict::Fail,
                    format!("a part in m among parts in {UOM} was accepted"),
                )
            }
            None => finding(
                "growing.index.inconsistent",
                "§11.2.1.6, §3.7.3",
                "Each key is answered",
                Verdict::Fail,
                "s4: neither put nor refused",
            ),
        },
        Err(why) => failed("growing.index.inconsistent", "§11.2.1.6", "The store MUST answer PutParts", Some(6), why),
    });

    // ReplacePartsByRange refusals: the object stays as it was.
    let middle = md_interval(2000.0, 3000.0, UOM, &datum);
    report.findings.push(replace_refused(
        client,
        seen,
        uri,
        &parts,
        &middle,
        part("s2b", 2500.0, 3500.0, UOM),
        "growing.replace.uncovered",
        "§11.2.1.8 points 2.b, 2.e",
        "A replacement part not covered by deleteInterval fails the whole operation with EINVALID_OPERATION (32), and the store stays as it was",
    ));
    report.findings.push(replace_refused(
        client,
        seen,
        uri,
        &parts,
        &middle,
        part("s1", 2100.0, 2900.0, UOM),
        "growing.replace.uid-outside",
        "§11.2.1.8 points 2.d, 2.e",
        "A replacement part with the uid of a part the deletion leaves fails the whole operation with EINVALID_OPERATION (32), and the store stays as it was",
    ));

    // A header with parts, for an object that exists.
    let with_parts = object(
        uri,
        geometry_xml(uuid, wellbore, &[section_xml("s1", 1000.0, 2000.0, UOM, false)]),
    );
    report.findings.push(match timed(seen, "PutGrowingDataObjectsHeader", || {
        put_growing_headers(client, std::slice::from_ref(&with_parts))
    }) {
        Ok(answers) => match answers.get(uri) {
            Some(Err(why)) if update_denied(why) => finding(
                "growing.header.update-with-parts",
                "§11.2.1.5 point 2.b.ii",
                "A header that carries parts for an existing growing data object is rejected with EUPDATEGROWINGOBJECT_DENIED (23)",
                Verdict::Pass,
                format!("{uri}: refused, {}", said(why)),
            ),
            Some(Err(why)) => finding(
                "growing.header.update-with-parts",
                "§11.2.1.5 point 2.b.ii",
                "A header that carries parts for an existing growing data object is rejected with EUPDATEGROWINGOBJECT_DENIED (23)",
                Verdict::Fail,
                format!("{uri}: refused with another code: {}", said(why)),
            ),
            Some(Ok(())) => finding(
                "growing.header.update-with-parts",
                "§11.2.1.5 point 2.b.ii",
                "A header that carries parts for an existing growing data object is rejected with EUPDATEGROWINGOBJECT_DENIED (23)",
                Verdict::Fail,
                format!("{uri}: accepted"),
            ),
            None => finding(
                "growing.header.update-with-parts",
                "§11.2.1.5, §3.7.3",
                "Each key is answered",
                Verdict::Fail,
                format!("{uri}: neither put nor refused"),
            ),
        },
        Err(why) => failed(
            "growing.header.update-with-parts",
            "§11.2.1.5",
            "The store MUST answer PutGrowingDataObjectsHeader",
            Some(6),
            why,
        ),
    });

    // DeleteParts, and the part is gone.
    let last = SECTIONS[2].0.to_string();
    report.findings.push(match timed(seen, "DeleteParts", || {
        delete_parts(client, uri, std::slice::from_ref(&last))
    }) {
        Ok(answers) => match answers.get(&last) {
            Some(Ok(())) => {
                let after = timed(seen, "GetParts", || {
                    get_parts(client, uri, std::slice::from_ref(&last), FORMAT)
                });
                match after.as_ref().map(|answers| answers.get(&last)) {
                    Ok(Some(Err(_))) => finding(
                        "growing.parts.delete",
                        "§11.2.1.7, §11.2.1.3 point 3",
                        "DeleteParts deletes the part and answers for it by key; the part is not returned afterwards",
                        Verdict::Pass,
                        format!("{last} deleted, then refused by GetParts"),
                    ),
                    Ok(Some(Ok(_))) => finding(
                        "growing.parts.delete",
                        "§11.2.1.7",
                        "A deleted part is not returned afterwards",
                        Verdict::Fail,
                        format!("{last}: deleted, and still returned by GetParts"),
                    ),
                    Ok(None) => finding(
                        "growing.parts.delete",
                        "§11.2.1.3, §3.7.3",
                        "Each key is answered",
                        Verdict::Fail,
                        format!("{last}: GetParts neither answered nor refused"),
                    ),
                    Err(why) => finding(
                        "growing.parts.delete",
                        "§11.2.1.3",
                        "The store MUST answer GetParts",
                        Verdict::Fail,
                        format!("not answered: {why}"),
                    ),
                }
            }
            Some(Err(why)) => finding(
                "growing.parts.delete",
                "§11.2.1.7",
                "DeleteParts deletes the part and answers for it by key",
                Verdict::Fail,
                format!("{last}: refused: {}", said(why)),
            ),
            None => finding(
                "growing.parts.delete",
                "§11.2.1.7, §3.7.3",
                "Each key is answered",
                Verdict::Fail,
                format!("{last}: neither deleted nor refused"),
            ),
        },
        Err(why) => failed("growing.parts.delete", "§11.2.1.7", "The store MUST answer DeleteParts", Some(6), why),
    });
    true
}

/// GetParts of `parts`' uids: each returned with the bytes it was put with.
fn same_parts<K: Session>(
    client: &mut K,
    seen: &mut Seen,
    uri: &str,
    parts: &[ObjectPart],
    id: &'static str,
    section: &'static str,
    rule: &'static str,
) -> Finding {
    let uids: Vec<String> = parts.iter().map(|p| p.uid.clone()).collect();
    match timed(seen, "GetParts", || get_parts(client, uri, &uids, FORMAT)) {
        Ok(answers) => {
            let wrong: Vec<String> = parts
                .iter()
                .filter_map(|sent| match answers.get(&sent.uid) {
                    Some(Ok(back)) if back.data == sent.data => None,
                    // A store may write the XML out again: the part is its
                    // own as long as it carries its uid.
                    Some(Ok(back)) if uid_in(&back.data, &sent.uid) => None,
                    Some(Ok(_)) => Some(format!("{}: returned without its uid", sent.uid)),
                    Some(Err(why)) => Some(format!("{}: refused: {}", sent.uid, said(why))),
                    None => Some(format!("{}: neither returned nor refused", sent.uid)),
                })
                .collect();
            finding(
                id,
                section,
                rule,
                if wrong.is_empty() {
                    Verdict::Pass
                } else {
                    Verdict::Fail
                },
                if wrong.is_empty() {
                    format!("{uri}: {} part(s) returned as put", parts.len())
                } else {
                    wrong.join("; ")
                },
            )
        }
        Err(why) => failed(id, section, "The store MUST answer GetParts", Some(6), why),
    }
}

/// A `ReplacePartsByRange` the store must refuse with `EINVALID_OPERATION`
/// (32), and the parts read back unchanged (§11.2.1.8 point 2.e.i: « the
/// store MUST be in the state it was in before »).
#[allow(clippy::too_many_arguments)]
fn replace_refused<K: Session>(
    client: &mut K,
    seen: &mut Seen,
    uri: &str,
    parts: &[ObjectPart],
    interval: &retp_types::datatypes::object::IndexInterval,
    replacement: ObjectPart,
    id: &'static str,
    section: &'static str,
    rule: &'static str,
) -> Finding {
    let answer = timed(seen, "ReplacePartsByRange", || {
        replace_parts_by_range(
            client,
            uri,
            interval,
            false,
            std::slice::from_ref(&replacement),
            FORMAT,
        )
    });
    let refusal = match answer {
        Ok(Err(why)) if why.code == retp_proto::wire::EtpError::EINVALID_OPERATION.code() => None,
        Ok(Err(why)) => Some(format!("refused with another code: {}", said(&why))),
        Ok(Ok(())) => Some("accepted".to_string()),
        Err(why) => Some(format!("not answered: {why}")),
    };
    let unchanged = same_parts(client, seen, uri, parts, id, section, rule);
    match (refusal, unchanged.verdict) {
        (None, Verdict::Pass) => finding(
            id,
            section,
            rule,
            Verdict::Pass,
            format!("{uri}: EINVALID_OPERATION, and the parts read back unchanged"),
        ),
        (None, _) => finding(
            id,
            section,
            rule,
            Verdict::Fail,
            format!("{uri}: refused, but the parts changed: {}", unchanged.said),
        ),
        (Some(what), verdict) => finding(
            id,
            section,
            rule,
            Verdict::Fail,
            format!(
                "{uri}: {what}{}",
                if verdict == Verdict::Pass {
                    String::new()
                } else {
                    format!("; afterwards: {}", unchanged.said)
                }
            ),
        ),
    }
}

/// The object written whole through Store (4), with its parts, then put
/// again. Whether the object was written.
fn store_path<K: Session>(
    client: &mut K,
    seen: &mut Seen,
    report: &mut Report,
    uri: &str,
    uuid: &str,
    wellbore: &str,
) -> bool {
    let sections: Vec<String> = SECTIONS
        .iter()
        .map(|(uid, top, base)| section_xml(uid, *top, *base, UOM, false))
        .collect();
    let whole = object(uri, geometry_xml(uuid, wellbore, &sections));
    // What the parts are, as GrowingObject reads them: their uids are the
    // judge, the bytes are the store's to write out.
    let parts: Vec<ObjectPart> = SECTIONS
        .iter()
        .map(|(uid, top, base)| part(uid, *top, *base, UOM))
        .collect();
    let put = timed(seen, "PutDataObjects", || {
        put_data_objects(client, std::slice::from_ref(&whole), false)
    });
    let created = matches!(put.as_ref().map(|answers| answers.get(uri)), Ok(Some(Ok(_))));
    if !created {
        report.findings.push(finding(
            "growing.store.create-with-parts",
            "§9.2.2 row 21.2, §11.2.2 row 6.1.a",
            "PutDataObjects adds a new growing data object with its parts",
            Verdict::Fail,
            match &put {
                Ok(answers) => match answers.get(uri) {
                    Some(Err(why)) => format!("{uri}: refused: {}", said(why)),
                    _ => format!("{uri}: neither put nor refused"),
                },
                Err(why) => format!("not answered: {why}"),
            },
        ));
        return false;
    }
    report.findings.push(same_parts(
        client,
        seen,
        uri,
        &parts,
        "growing.store.create-with-parts",
        "§9.2.2 row 21.2-3, §11.2.2 row 6.1.a",
        "PutDataObjects adds a new growing data object with its parts, which GetParts then returns by uid",
    ));
    let again = timed(seen, "PutDataObjects", || {
        put_data_objects(client, std::slice::from_ref(&whole), false)
    });
    let refusal = match again.as_ref().map(|answers| answers.get(uri)) {
        Ok(Some(Err(why))) if update_denied(why) => None,
        Ok(Some(Err(why))) => Some(format!("refused with another code: {}", said(why))),
        Ok(Some(Ok(_))) => Some("accepted - an update of a growing data object through Store".to_string()),
        Ok(None) => Some("neither put nor refused".to_string()),
        Err(why) => Some(format!("not answered: {why}")),
    };
    let kept = same_parts(
        client,
        seen,
        uri,
        &parts,
        "growing.store.update-denied",
        "§9.2.2 row 21.4.a",
        "PutDataObjects of a growing data object that exists is rejected with EUPDATEGROWINGOBJECT_DENIED (23)",
    );
    report.findings.push(finding(
        "growing.store.update-denied",
        "§9.2.2 row 21.4.a",
        "All updates to an existing growing data object go through GrowingObject (6): a PutDataObjects of it is rejected with EUPDATEGROWINGOBJECT_DENIED (23)",
        if refusal.is_none() && kept.verdict == Verdict::Pass {
            Verdict::Pass
        } else {
            Verdict::Fail
        },
        match refusal {
            None if kept.verdict == Verdict::Pass => format!("{uri}: EUPDATEGROWINGOBJECT_DENIED, the parts kept"),
            None => format!("{uri}: refused, but afterwards: {}", kept.said),
            Some(what) => format!("{uri}: {what}"),
        },
    ));
    true
}

/// Delete what the suite wrote - unless the store added objects of its own
/// meanwhile, which the suite keeps everything for, as everywhere.
fn clean_up<K: Session>(
    client: &mut K,
    seen: &mut Seen,
    report: &mut Report,
    space: &str,
    before: &[String],
    discovery: bool,
    written: &[String],
) {
    if written.is_empty() {
        return;
    }
    let made = if discovery {
        store_made(client, seen, space, before)
    } else {
        Vec::new()
    };
    if !made.is_empty() {
        note_kept(report, space, &made);
        return;
    }
    let mut left = Vec::new();
    for uri in written {
        match delete_ours(client, seen, space, uri) {
            Ok(answers) if matches!(answers.get(uri), Some(Ok(_))) => {}
            Ok(answers) => left.push(match answers.get(uri) {
                Some(Err(why)) => format!("{uri} ({})", said(why)),
                _ => format!("{uri} (neither deleted nor refused)"),
            }),
            Err(why) => left.push(format!("{uri} ({why})")),
        }
    }
    if !left.is_empty() {
        report.notes.push(format!(
            "The growing data object checks could not delete what they wrote: {}.",
            left.join(", ")
        ));
    }
}
