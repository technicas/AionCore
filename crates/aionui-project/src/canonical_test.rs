use super::*;

/// Build a `file:` URI for a test path. A Windows path must carry a drive or
/// `Url::to_file_path` rejects it, so `/a/b` maps to `file:///C:/a/b` there.
fn u(path: &str) -> String {
    if cfg!(windows) {
        format!("file:///C:{path}")
    } else {
        format!("file://{path}")
    }
}

#[test]
fn drops_trailing_slash() {
    assert_eq!(canonicalize(&u("/a/b/")).unwrap(), canonicalize(&u("/a/b")).unwrap());
}

#[test]
fn resolves_dot_dot_lexically() {
    assert_eq!(
        canonicalize(&u("/a/b/../c")).unwrap(),
        canonicalize(&u("/a/c")).unwrap()
    );
}

#[test]
fn resolves_single_dot() {
    assert_eq!(canonicalize(&u("/a/./b")).unwrap(), canonicalize(&u("/a/b")).unwrap());
}

#[test]
fn collapses_repeated_separators() {
    assert_eq!(canonicalize(&u("/a//b")).unwrap(), canonicalize(&u("/a/b")).unwrap());
}

#[test]
fn dot_dot_above_root_is_clamped_not_errored() {
    // Lexical clamp to root; containment (not canonicalize) rejects escapes.
    assert_eq!(canonicalize(&u("/../../a")).unwrap(), canonicalize(&u("/a")).unwrap());
}

#[test]
fn is_deterministic() {
    let a = canonicalize(&u("/Users/me/proj")).unwrap();
    let b = canonicalize(&u("/Users/me/proj")).unwrap();
    assert_eq!(a, b);
}

#[test]
fn casing_folds_per_platform() {
    let mixed = canonicalize(&u("/Users/Me/Aion")).unwrap();
    let lower = canonicalize(&u("/users/me/aion")).unwrap();
    if IGNORE_PATH_CASING {
        // macOS / Windows: same folder. Casing is folded, but the drive letter
        // itself is part of the platform URI, so compare case-insensitively.
        assert_eq!(mixed, lower);
        assert_eq!(
            mixed.as_str().to_ascii_lowercase(),
            u("/users/me/aion").to_ascii_lowercase()
        );
    } else {
        // Linux: two distinct folders.
        assert_ne!(mixed, lower);
    }
}

#[test]
fn symlink_dir_is_not_its_target_lexically() {
    // Pure lexical identity: two distinct path strings are two distinct
    // folders regardless of any on-disk symlink relationship.
    let link = canonicalize(&u("/a/link")).unwrap();
    let target = canonicalize(&u("/a/target")).unwrap();
    assert_ne!(link, target);
}

#[test]
fn unsupported_scheme_is_rejected() {
    let err = canonicalize("ssh://host/home/me/project").unwrap_err();
    assert_eq!(err.code(), "unsupported_resource_scheme");
}

#[test]
fn parse_scheme_accepts_file_rejects_others() {
    assert_eq!(parse_scheme(&u("/a")).unwrap(), Scheme::File);
    assert_eq!(
        parse_scheme("ssh://h/p").unwrap_err().code(),
        "unsupported_resource_scheme"
    );
}

#[test]
fn basename_is_final_segment() {
    let c = canonicalize(&u("/Users/me/aion")).unwrap();
    assert_eq!(basename(&c), "aion");
}

#[test]
fn fs_path_roundtrips_canonical() {
    let c = canonicalize(&u("/Users/me/aion")).unwrap();
    let p = fs_path(&c).unwrap();
    // Re-deriving the file uri from the path reproduces the canonical string.
    assert_eq!(to_file_uri(&p).unwrap(), c.as_str());
}

#[test]
fn to_file_uri_does_not_fold_casing() {
    // to_file_uri is raw capture, not identity: casing is preserved. Windows
    // needs a drive-qualified path for `Url::from_file_path`.
    let path = if cfg!(windows) {
        std::path::Path::new("C:/Users/Me/Aion")
    } else {
        std::path::Path::new("/Users/Me/Aion")
    };
    let uri = to_file_uri(path).unwrap();
    assert_eq!(uri, u("/Users/Me/Aion"));
}
