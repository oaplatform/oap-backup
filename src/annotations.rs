//! The `oap/backup-*` pod annotations, and how they describe a backup [`Target`].

use std::collections::{BTreeMap, HashSet};
use std::fmt;

use k8s_openapi::api::core::v1::Pod;
use serde::{Deserialize, Serialize};

use crate::bail;
use crate::clock::Time;
use crate::error::{Error, Result};
use crate::flags::parse_bool;
use crate::schedule::Schedule;
use crate::textfmt::{parse_int, quote};

// Pod annotations understood by oap-backup. A backup command (COMMAND, COMMAND_CONFIG_MAP or COMMAND_SECRET) opts a pod
// in; all other keys are validated only for opted-in pods.
pub const COMMAND: &str = "oap/backup-command";
pub const SCHEDULE: &str = "oap/backup-schedule";
pub const FILE_FOLDER: &str = "oap/backup-file-folder";
pub const FILE_EXTENSION: &str = "oap/backup-file-extension";
pub const RETENTION_KEEP_LAST: &str = "oap/backup-retention-keep-last";
pub const CONTAINER: &str = "oap/backup-container";
pub const EXTERNAL_IMAGE: &str = "oap/backup-external-container-image";
pub const MODE: &str = "oap/backup-mode";
pub const PARTS: &str = "oap/backup-parts";
pub const PARTS_COMMAND: &str = "oap/backup-parts-command";
pub const COMPRESSION: &str = "oap/backup-compression";
pub const COMPRESSION_LEVEL: &str = "oap/backup-compression-level";

// A command can instead be a script stored in a ConfigMap or Secret of the pod's namespace: the annotation holds the
// object's name and the matching *_FIELD annotation, which is then required, the field in it.
pub const COMMAND_CONFIG_MAP: &str = "oap/backup-command-configmap";
pub const COMMAND_SECRET: &str = "oap/backup-command-secret";
pub const COMMAND_FIELD: &str = "oap/backup-command-field";
pub const PARTS_COMMAND_CONFIG_MAP: &str = "oap/backup-parts-command-configmap";
pub const PARTS_COMMAND_SECRET: &str = "oap/backup-parts-command-secret";
pub const PARTS_COMMAND_FIELD: &str = "oap/backup-parts-command-field";

/// The only value of the MODE annotation, and the default: the command runs in a pod of its own, next to a container
/// that uploads its output. The annotation remains for pods that already have it.
const MODE_SIDECAR: &str = "sidecar";
/// A former value of the MODE annotation, rejected with a hint.
const MODE_EXEC: &str = "exec";

/// Is replaced by the part id in the backup command of a partitioned target. It is required there.
pub const PART_PLACEHOLDER: &str = "{PART_ID}";
/// What a parts command prints for an unchanged part.
pub const PART_SKIP: &str = "SKIP";
/// The common prefix of all backup file names.
pub const FILE_PREFIX: &str = "backup-";

/// The kinds of a [`Ref`].
pub const REF_CONFIG_MAP: &str = "configmap";
pub const REF_SECRET: &str = "secret";

/// Points at a script stored in one field of a ConfigMap or Secret in the pod's namespace. The default value means "no
/// reference": the command is inline.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct Ref {
    /// [`REF_CONFIG_MAP`] or [`REF_SECRET`].
    pub kind: String,
    /// The name of the ConfigMap or Secret.
    pub name: String,
    /// The key of the script in its data.
    pub field: String,
}

impl Ref {
    pub fn is_none(&self) -> bool {
        *self == Ref::default()
    }
}

/// `<kind> <name>/<field>`, e.g. `configmap scripts/backup.sh`.
impl fmt::Display for Ref {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_none() {
            return Ok(());
        }
        write!(f, "{} {}/{}", self.kind, self.name, self.field)
    }
}

/// How oap-backup compresses the output of a command. `None`, the default, stores it as is.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Codec {
    #[default]
    #[serde(alias = "")]
    None,
    Gzip,
    Zstd,
}

impl Codec {
    const COMPRESSING: [Codec; 2] = [Codec::Gzip, Codec::Zstd];

    pub fn name(self) -> &'static str {
        match self {
            Codec::None => "none",
            Codec::Gzip => "gzip",
            Codec::Zstd => "zstd",
        }
    }

    pub fn parse(name: &str) -> Option<Codec> {
        [Codec::None, Codec::Gzip, Codec::Zstd]
            .into_iter()
            .find(|c| c.name() == name)
    }

    /// What the codec appends to the file name.
    pub fn suffix(self) -> &'static str {
        match self {
            Codec::None => "",
            Codec::Gzip => ".gz",
            Codec::Zstd => ".zst",
        }
    }

    fn max_level(self) -> i64 {
        match self {
            Codec::None => 0,
            Codec::Gzip => 9,
            Codec::Zstd => 22,
        }
    }
}

impl fmt::Display for Codec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// One pod to back up, as described by its annotations.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct Target {
    pub namespace: String,
    pub pod: String,
    pub container: String,
    /// The inline backup command. It is empty when the command is the script that `command_from` points at.
    pub command: String,
    pub command_from: Ref,
    pub schedule: String,
    pub file_folder: String,
    pub file_extension: String,
    pub retention_keep_last: usize,
    /// The image the commands run with, in a pod that has the source container's env and volumes.
    pub external_image: String,
    /// Enables partitioned backups: the parts command (`parts_command` inline, or the script at `parts_command_from`)
    /// lists the parts and the backup command, which contains [`PART_PLACEHOLDER`], runs once per changed part.
    pub parts: bool,
    pub parts_command: String,
    pub parts_command_from: Ref,
    /// As annotated. It is not used when the extension says the output is already compressed: see [`Target::codec`].
    pub compression: Codec,
    /// The codec's level; 0 selects the codec's default.
    pub compression_level: i32,
}

impl Target {
    /// Identifies the target: `<namespace>/<pod>`.
    pub fn key(&self) -> String {
        format!("{}/{}", self.namespace, self.pod)
    }

    /// Whether the command's own output is compressed: the extension ends in `.gz` or `.zst` (e.g. mongodump --gzip).
    /// Such output is stored as is.
    pub fn precompressed(&self) -> bool {
        Codec::COMPRESSING
            .iter()
            .any(|c| self.file_extension.ends_with(c.suffix()))
    }

    /// The codec oap-backup must compress the command output with.
    pub fn codec(&self) -> Codec {
        if self.precompressed() {
            Codec::None
        } else {
            self.compression
        }
    }

    /// The file name suffix of every new backup of this target.
    pub fn suffix(&self) -> String {
        format!("{}{}", self.file_extension, self.codec().suffix())
    }

    /// The suffixes of this target's backup files under any codec. Besides [`Target::suffix`] it has the ones of
    /// backups made before the COMPRESSION annotation was changed, so they stay subject to retention instead of being
    /// foreign.
    pub fn suffixes(&self) -> Vec<String> {
        let mut out = vec![self.file_extension.clone()];
        if !self.precompressed() {
            out.extend(
                Codec::COMPRESSING
                    .iter()
                    .map(|c| format!("{}{}", self.file_extension, c.suffix())),
            );
        }
        out
    }

    /// Whether a file name ends with one of [`Target::suffixes`].
    pub fn is_backup_file(&self, file_name: &str) -> bool {
        self.suffixes().iter().any(|s| file_name.ends_with(s))
    }

    /// `backup-<YYYYMMDDHHMMSS><suffix>`
    pub fn file_name(&self, at: Time) -> String {
        format!("{FILE_PREFIX}{}{}", at.compact(), self.suffix())
    }

    /// The time in a backup file name of this target, or None for any name that is not
    /// `backup-<YYYYMMDDHHMMSS><suffix>` with one of [`Target::suffixes`].
    pub fn timestamp(&self, file_name: &str) -> Option<Time> {
        let raw = file_name.strip_prefix(FILE_PREFIX)?;
        self.suffixes()
            .iter()
            .find_map(|s| Time::parse_compact(raw.strip_suffix(s.as_str())?))
    }

    /// The storage folder of one part: `<file-folder>/<id>`.
    pub fn part_folder(&self, id: &str) -> String {
        format!("{}/{id}", self.file_folder)
    }

    /// The backup command for people: the inline command, or the reference to its script, never a script's content.
    pub fn command_display(&self) -> String {
        match self.command_from.is_none() {
            true => self.command.clone(),
            false => self.command_from.to_string(),
        }
    }

    /// [`Target::command_display`] of the parts command.
    pub fn parts_command_display(&self) -> String {
        match self.parts_command_from.is_none() {
            true => self.parts_command.clone(),
            false => self.parts_command_from.to_string(),
        }
    }
}

/// The backup command of one part: command with every [`PART_PLACEHOLDER`] replaced by id.
pub fn for_part(command: &str, id: &str) -> String {
    command.replace(PART_PLACEHOLDER, id)
}

/// Part ids are limited to names that are safe both as a storage folder and inside a shell command.
pub fn valid_part_id(id: &str) -> bool {
    id.starts_with(|c: char| c.is_ascii_alphanumeric())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// One line of a parts command's output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Part {
    pub id: String,
    /// The part's modification time, which names the backup file. None means the part is unchanged and must not be
    /// backed up.
    pub changed: Option<Time>,
}

/// Parses the output of a parts command: one `<part>=<YYYYMMDDHHMMSS>` (changed) or `<part>=SKIP` (unchanged) per line.
/// Blank lines and `#` comments, including trailing ones, are ignored.
pub fn parse_part_list(output: &str) -> Result<Vec<Part>> {
    let mut parts = Vec::new();
    let mut seen = HashSet::new();
    for (n, line) in output.split('\n').enumerate() {
        let n = n + 1;
        let line = line.split('#').next().unwrap_or_default().trim();
        if line.is_empty() {
            continue;
        }
        let Some((id, value)) = line.split_once('=') else {
            bail!(
                "line {n}: {} is not <part>=<YYYYMMDDHHMMSS> or <part>={PART_SKIP}",
                quote(line)
            );
        };
        let (id, value) = (id.trim(), value.trim());
        if !valid_part_id(id) {
            bail!(
                "line {n}: invalid part id {} (allowed: letters, digits, '.', '_', '-')",
                quote(id)
            );
        }
        if !seen.insert(id) {
            bail!("line {n}: part {} listed twice", quote(id));
        }
        let changed = match value {
            PART_SKIP => None,
            _ => match Time::parse_compact(value) {
                Some(t) => Some(t),
                None => bail!(
                    "line {n}: part {}: timestamp {} is not YYYYMMDDHHMMSS",
                    quote(id),
                    quote(value)
                ),
            },
        };
        parts.push(Part {
            id: id.into(),
            changed,
        });
    }
    Ok(parts)
}

/// The annotations of one command: inline, or a script in a ConfigMap or Secret plus its field.
struct CommandKeys {
    inline: &'static str,
    config_map: &'static str,
    secret: &'static str,
    field: &'static str,
}

const BACKUP_COMMAND: CommandKeys = CommandKeys {
    inline: COMMAND,
    config_map: COMMAND_CONFIG_MAP,
    secret: COMMAND_SECRET,
    field: COMMAND_FIELD,
};
const LIST_COMMAND: CommandKeys = CommandKeys {
    inline: PARTS_COMMAND,
    config_map: PARTS_COMMAND_CONFIG_MAP,
    secret: PARTS_COMMAND_SECRET,
    field: PARTS_COMMAND_FIELD,
};

type Annotations = BTreeMap<String, String>;

/// Reads one command, inline or as a reference. None if none of its annotations is set. Exactly one of the inline,
/// ConfigMap and Secret forms may be set; a reference requires the field annotation, and the field annotation requires
/// a reference.
fn parse_command(ann: &Annotations, keys: &CommandKeys) -> Result<Option<(String, Ref)>> {
    let set: Vec<(&str, &String)> = [keys.inline, keys.config_map, keys.secret]
        .into_iter()
        .filter_map(|k| Some((k, ann.get(k)?)))
        .collect();
    let field = ann.get(keys.field);
    let (key, value) = match set[..] {
        [] if field.is_none() => return Ok(None),
        [] => bail!(
            "annotation {}: requires {} or {}",
            keys.field,
            keys.config_map,
            keys.secret
        ),
        [one] => one,
        _ => {
            let names: Vec<&str> = set.iter().map(|(k, _)| *k).collect();
            bail!(
                "annotations {}: only one of them may be set",
                names.join(", ")
            );
        }
    };
    if key == keys.inline {
        if field.is_some() {
            bail!(
                "annotation {}: requires {} or {}, not {key}",
                keys.field,
                keys.config_map,
                keys.secret
            );
        }
        if value.trim().is_empty() {
            bail!("annotation {key} must not be empty");
        }
        return Ok(Some((value.clone(), Ref::default())));
    }
    let kind = if key == keys.secret {
        REF_SECRET
    } else {
        REF_CONFIG_MAP
    };
    let name = value.trim();
    if name.is_empty() {
        bail!("annotation {key} must not be empty: it is the {kind}'s name");
    }
    let field = field.map_or("", |f| f.trim());
    if field.is_empty() {
        bail!("missing required annotation {} ({key} is set)", keys.field);
    }
    Ok(Some((
        String::new(),
        Ref {
            kind: kind.into(),
            name: name.into(),
            field: field.into(),
        },
    )))
}

/// Reads the `oap/backup-*` annotations of pod. None when it has no backup command annotation. An error names the
/// offending annotation; the pod must then be skipped.
pub fn parse(pod: &Pod, default_schedule: &str) -> Result<Option<Target>> {
    let empty = Annotations::new();
    let ann = pod.metadata.annotations.as_ref().unwrap_or(&empty);
    let Some((command, command_from)) = parse_command(ann, &BACKUP_COMMAND)? else {
        return Ok(None);
    };
    let raw = |key: &str| ann.get(key).map_or("", String::as_str);
    let value = |key: &str| raw(key).trim();

    let schedule = match value(SCHEDULE) {
        "" => default_schedule,
        s => s,
    };
    if let Err(e) = Schedule::parse(schedule) {
        bail!(
            "annotation {SCHEDULE}: invalid schedule {}: {e}",
            quote(schedule)
        );
    }
    let file_folder = clean_folder(raw(FILE_FOLDER))?;

    let file_extension = value(FILE_EXTENSION);
    if file_extension.is_empty() {
        bail!("missing required annotation {FILE_EXTENSION}");
    }
    if file_extension.contains(['/', '\\']) {
        bail!(
            "annotation {FILE_EXTENSION}: {} must not contain path separators",
            quote(file_extension)
        );
    }

    if value(RETENTION_KEEP_LAST).is_empty() {
        bail!("missing required annotation {RETENTION_KEEP_LAST}");
    }
    let retention_keep_last = match parse_int(value(RETENTION_KEEP_LAST)).map(usize::try_from) {
        Ok(Ok(n)) if n >= 1 => n,
        _ => {
            bail!(
                "annotation {RETENTION_KEEP_LAST}: {} must be an integer >= 1",
                quote(raw(RETENTION_KEEP_LAST))
            )
        }
    };

    let container = resolve_container(pod, value(CONTAINER))?;
    let (compression, compression_level) =
        parse_compression(raw(COMPRESSION), raw(COMPRESSION_LEVEL))?;

    match value(MODE).to_lowercase().as_str() {
        "" | MODE_SIDECAR => {}
        MODE_EXEC => bail!(
            "annotation {MODE}: {MODE_EXEC} is no longer supported: the command runs in a pod of its own, with the \
             image in {EXTERNAL_IMAGE}; remove the annotation"
        ),
        _ => bail!(
            "annotation {MODE}: {} must be {MODE_SIDECAR}",
            quote(raw(MODE))
        ),
    }
    let external_image = value(EXTERNAL_IMAGE);
    if external_image.is_empty() {
        bail!(
            "missing required annotation {EXTERNAL_IMAGE}: the command runs in a pod of its own, with this image"
        );
    }

    let parts = match value(PARTS) {
        "" => false,
        v => match parse_bool(v) {
            Some(parts) => parts,
            None => bail!(
                "annotation {PARTS}: {} must be true or false",
                quote(raw(PARTS))
            ),
        },
    };
    let (mut parts_command, mut parts_command_from) = (String::new(), Ref::default());
    if parts {
        (parts_command, parts_command_from) = parse_command(ann, &LIST_COMMAND)?.ok_or_else(|| {
            Error::new(format!(
                "missing required annotation {PARTS_COMMAND}, {PARTS_COMMAND_CONFIG_MAP} or {PARTS_COMMAND_SECRET} \
                 ({PARTS} is true)"
            ))
        })?;
        // A script's content is only known when the backup runs; the upload container checks it then.
        if command_from.is_none() && !command.contains(PART_PLACEHOLDER) {
            bail!("annotation {COMMAND}: must contain {PART_PLACEHOLDER} when {PARTS} is true");
        }
    }

    Ok(Some(Target {
        namespace: pod.metadata.namespace.clone().unwrap_or_default(),
        pod: pod.metadata.name.clone().unwrap_or_default(),
        container,
        command,
        command_from,
        schedule: schedule.into(),
        file_folder,
        file_extension: file_extension.into(),
        retention_keep_last,
        external_image: external_image.into(),
        parts,
        parts_command,
        parts_command_from,
        compression,
        compression_level,
    }))
}

fn parse_compression(raw_codec: &str, raw_level: &str) -> Result<(Codec, i32)> {
    let codec = match raw_codec.trim().to_lowercase().as_str() {
        "" => Codec::None,
        name => match Codec::parse(name) {
            Some(codec) => codec,
            None => bail!(
                "annotation {COMPRESSION}: {} must be none, gzip or zstd",
                quote(raw_codec)
            ),
        },
    };
    let level = raw_level.trim();
    if level.is_empty() {
        return Ok((codec, 0));
    }
    if codec == Codec::None {
        // Ignoring the level would hide a forgotten or misspelt codec.
        bail!("annotation {COMPRESSION_LEVEL}: requires {COMPRESSION} gzip or zstd");
    }
    match parse_int(level) {
        Ok(n) if (1..=codec.max_level()).contains(&n) => Ok((codec, n as i32)),
        _ => bail!(
            "annotation {COMPRESSION_LEVEL}: {} must be an integer from 1 to {} for {codec}",
            quote(raw_level),
            codec.max_level()
        ),
    }
}

/// Trims surrounding slashes and rejects empty values and `.` / `..` segments, so a folder can never escape the storage
/// root.
fn clean_folder(raw: &str) -> Result<String> {
    let folder = raw.trim().trim_matches('/');
    if folder.is_empty() {
        bail!("missing required annotation {FILE_FOLDER}");
    }
    if folder
        .split('/')
        .any(|segment| matches!(segment, "" | "." | ".."))
    {
        bail!("annotation {FILE_FOLDER}: invalid folder {}", quote(raw));
    }
    Ok(folder.into())
}

/// The annotated container (which must exist in the pod spec) or, without the annotation, the pod's first container.
fn resolve_container(pod: &Pod, name: &str) -> Result<String> {
    let containers = pod
        .spec
        .as_ref()
        .map(|s| s.containers.as_slice())
        .unwrap_or_default();
    if name.is_empty() {
        return match containers.first() {
            Some(c) => Ok(c.name.clone()),
            None => bail!("pod has no containers, cannot resolve the container to back up"),
        };
    }
    if containers.iter().any(|c| c.name == name) {
        return Ok(name.into());
    }
    bail!(
        "annotation {CONTAINER}: container {} not found in pod spec",
        quote(name)
    );
}
