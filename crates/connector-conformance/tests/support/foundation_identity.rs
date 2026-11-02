use super::*;

fn digest(hex: &str) -> Fingerprint {
    let mut bytes = [0; 32];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16).unwrap();
    }
    Fingerprint::from_digest(bytes)
}
fn bytes(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&hex[index..index + 2], 16).unwrap())
        .collect()
}

#[test]
fn foundation_identity_golden_vectors() {
    // Independently specified v2 byte vectors, SHA-256 computed with Python's
    // hashlib, not this implementation. Escapes are literal UTF-8, never Debug.
    let fields = vec![
        ConfigField {
            name: "s".into(),
            kind: ConfigType::Text,
            required: false,
        },
        ConfigField {
            name: "i".into(),
            kind: ConfigType::Integer,
            required: true,
        },
        ConfigField {
            name: "flag".into(),
            kind: ConfigType::Boolean,
            required: true,
        },
        ConfigField {
            name: "credential".into(),
            kind: ConfigType::Text,
            required: false,
        },
    ];
    let policy = ConfigSchema::for_connector(
        ComponentType(11),
        fields.clone(),
        1024,
        vec!["credential".into()],
    )
    .unwrap();
    let text = "é\"\\\n雪";
    let values = |integer| {
        [
            ("s".into(), ConfigValue::Text(text.into())),
            ("i".into(), ConfigValue::Integer(integer)),
            ("flag".into(), ConfigValue::Boolean(true)),
            ("credential".into(), ConfigValue::Text("secret".into())),
        ]
        .into()
    };
    let config = policy.validate(values(i64::MIN)).unwrap();
    assert_eq!(
        config.fingerprint(),
        digest("e415050ef6a26c313c96992fabcb331bf1de4e4865e9a162582d60bc89d3631f")
    );
    assert_eq!(
        config.recovery_fingerprint(),
        digest("7029763d400189322bcf06182e49e93740856023fe09cce5754d34cfc6051ca3")
    );
    assert_eq!(
        policy
            .validate(values(i64::MAX))
            .unwrap()
            .recovery_fingerprint(),
        digest("8b39411c1cfbdfca888c3150216e0cdc663f45d5b7341b9e57dcfea8c246f76d")
    );
    let mut reversed = fields;
    reversed.reverse();
    let equivalent =
        ConfigSchema::for_connector(ComponentType(11), reversed, 1024, vec!["credential".into()])
            .unwrap();
    equivalent.check(&config).unwrap(); // schema fields are a named set

    let field = Field::new("v\"\\é", DataType::Int64, false)
        .with_metadata([("z".into(), "雪".into()), ("a".into(), "\n".into())].into());
    let arrow = Schema::new_with_metadata(
        vec![field],
        [("z".into(), "last".into()), ("a".into(), "first".into())].into(),
    );
    let bound_schema =
        Arc::new(BoundSchema::new(Arc::new(arrow), vec![FieldId(1)], 1, 4096).unwrap());
    assert_eq!(
        bound_schema.fingerprint(),
        digest("f6b49b625eab7895d36384e740f0f8aa410eb1f8dbb74cf7cef3815001c3ee54")
    );
    let prerequisites = vec![
        Requirement {
            name: "z".into(),
            value: "verified".into(),
        },
        Requirement {
            name: "a".into(),
            value: text.into(),
        },
    ];
    let mut source_profile = source_profile(Boundedness::Bounded);
    source_profile.changes = ChangeMode::KeyedUpsert(vec![FieldId(1)]);
    source_profile.prerequisites = prerequisites.clone();
    let mut sink_profile = sink_profile(Commitment::RecoverableMarker);
    sink_profile.changes = source_profile.changes.clone();
    sink_profile.prerequisites = prerequisites.clone();
    let mut encoded = Vec::new();
    source_profile.encode_identity(&mut encoded).unwrap();
    assert_eq!(
        encoded,
        bytes(
            "000000010101000000000000000100000000000000000000000000000001020102000000000000000100000000000000610800000000000000c3a9225c0ae99baa01000000000000007a08000000000000007665726966696564"
        )
    );
    encoded.clear();
    sink_profile.encode_identity(&mut encoded).unwrap();
    assert_eq!(
        encoded,
        bytes(
            "01000101000000000000000100000000000000000000000000000001010001000102000000000000000100000000000000610800000000000000c3a9225c0ae99baa01000000000000007a08000000000000007665726966696564"
        )
    );
    let mut identity = bind_identity(ComponentType(11));
    identity.format = Fingerprint::of(b"golden-format");
    let source = SourceBinding::bind(
        identity.clone(),
        config.clone(),
        bound_schema.clone(),
        source_profile.clone(),
        &[source_profile.clone()],
        &prerequisites,
    )
    .unwrap();
    let sink = SinkBinding::bind(
        identity.clone(),
        config.clone(),
        bound_schema.clone(),
        sink_profile.clone(),
        &[sink_profile.clone()],
        &prerequisites,
    )
    .unwrap();
    assert_eq!(
        source.recovery_fingerprint(),
        digest("7fc2dd8573a0180ab97c9555ae648965f54644158a8b168e110a0b4fd70d87f9")
    );
    assert_eq!(
        sink.recovery_fingerprint(),
        digest("52fbb2b1d9ece26f0edf9577f30aa55b1cc8dfdbac1b199b62048aa486080b54")
    );
    source_profile.prerequisites.reverse();
    let reordered = SourceBinding::bind(
        identity,
        config.clone(),
        bound_schema.clone(),
        source_profile.clone(),
        &[source.profile().clone()],
        &prerequisites,
    )
    .unwrap();
    assert_eq!(
        source.recovery_fingerprint(),
        reordered.recovery_fingerprint()
    );
    let mut duplicate_profile = source_profile.clone();
    duplicate_profile.prerequisites.reverse();
    let first_offer = OfferedProfiles::new(
        bind_identity(ComponentType(11)),
        &config,
        &bound_schema,
        vec![source_profile.clone()],
    )
    .unwrap();
    let reordered_offer = OfferedProfiles::new(
        bind_identity(ComponentType(11)),
        &config,
        &bound_schema,
        vec![duplicate_profile.clone()],
    )
    .unwrap();
    reordered_offer.check(&first_offer.entries()[0]).unwrap();
    assert!(
        OfferedProfiles::new(
            bind_identity(ComponentType(11)),
            &config,
            &bound_schema,
            vec![source_profile.clone(), duplicate_profile]
        )
        .is_err()
    );
    source_profile
        .prerequisites
        .push(source_profile.prerequisites[0].clone());
    assert!(
        OfferedProfiles::new(
            bind_identity(ComponentType(11)),
            &config,
            &bound_schema,
            vec![source_profile]
        )
        .is_err()
    );
    // Missing and explicitly empty values are distinct encodings.
    let optional = ConfigSchema::new(
        vec![ConfigField {
            name: "x".into(),
            kind: ConfigType::Text,
            required: false,
        }],
        256,
    )
    .unwrap();
    assert_ne!(
        optional
            .validate(Default::default())
            .unwrap()
            .recovery_fingerprint(),
        optional
            .validate([("x".into(), ConfigValue::Text(String::new()))].into())
            .unwrap()
            .recovery_fingerprint()
    );
}

#[test]
fn foundation_keyed_profile_byte_boundaries() {
    let fixture = file::FileModel::new();
    let definition = fixture.definition();
    let config = default_config(definition.as_ref());
    for (value_bytes, valid) in [(4079, true), (4080, false), (4087, false)] {
        let mut source = source_profile(Boundedness::Bounded);
        source.changes = ChangeMode::KeyedUpsert(vec![FieldId(1)]);
        source.prerequisites = vec![Requirement {
            name: "n".into(),
            value: "x".repeat(value_bytes),
        }];
        let mut sink = sink_profile(Commitment::RecoverableMarker);
        sink.changes = source.changes.clone();
        sink.prerequisites = source.prerequisites.clone();
        if !valid {
            let mut unchanged = vec![42];
            assert_eq!(
                source.encode_identity(&mut unchanged).unwrap_err().code(),
                InvalidCode::Bounds
            );
            assert_eq!(unchanged, vec![42]);
            assert_eq!(
                sink.encode_identity(&mut unchanged).unwrap_err().code(),
                InvalidCode::Bounds
            );
            assert_eq!(unchanged, vec![42]);
        }
        assert_eq!(
            OfferedProfiles::new(
                bind_identity(ComponentType(11)),
                &config,
                &schema(),
                vec![source]
            )
            .is_ok(),
            valid
        );
        assert_eq!(
            OfferedProfiles::new(
                bind_identity(ComponentType(11)),
                &config,
                &schema(),
                vec![sink]
            )
            .is_ok(),
            valid
        );
    }
    for extra in ["x", "xx"] {
        let mut source = source_profile(Boundedness::Bounded);
        source.changes = ChangeMode::KeyedUpsert(vec![FieldId(1)]);
        source.prerequisites = vec![Requirement {
            name: "n".into(),
            value: "é".repeat(2039) + extra,
        }];
        assert_eq!(
            OfferedProfiles::new(
                bind_identity(ComponentType(11)),
                &config,
                &schema(),
                vec![source]
            )
            .is_ok(),
            extra.len() == 1
        );
    }
    let mut source = source_profile(Boundedness::Bounded);
    source.prerequisites = (0..17)
        .map(|n| Requirement {
            name: n.to_string(),
            value: String::new(),
        })
        .collect();
    let mut sink_count = sink_profile(Commitment::RecoverableMarker);
    sink_count.prerequisites = source.prerequisites.clone();
    assert_eq!(
        OfferedProfiles::new(
            bind_identity(ComponentType(11)),
            &config,
            &schema(),
            vec![sink_count]
        )
        .unwrap_err()
        .code(),
        InvalidCode::Bounds
    );
    assert_eq!(
        OfferedProfiles::new(
            bind_identity(ComponentType(11)),
            &config,
            &schema(),
            vec![source]
        )
        .unwrap_err()
        .code(),
        InvalidCode::Bounds
    );
    let mut sink = sink_profile(Commitment::RecoverableMarker);
    sink.changes = ChangeMode::KeyedUpsert((1..=65).map(FieldId).collect());
    let mut source_count = source_profile(Boundedness::Bounded);
    source_count.changes = sink.changes.clone();
    assert_eq!(
        OfferedProfiles::new(
            bind_identity(ComponentType(11)),
            &config,
            &schema(),
            vec![source_count]
        )
        .unwrap_err()
        .code(),
        InvalidCode::Bounds
    );
    assert_eq!(
        OfferedProfiles::new(
            bind_identity(ComponentType(11)),
            &config,
            &schema(),
            vec![sink]
        )
        .unwrap_err()
        .code(),
        InvalidCode::Bounds
    );
    let keys: Vec<_> = (0..64).map(|index| FieldId(u128::MAX - index)).collect();
    let fields: Vec<_> = (0..64)
        .map(|index| Field::new(format!("k{index}"), DataType::Int64, false))
        .collect();
    let many =
        Arc::new(BoundSchema::new(Arc::new(Schema::new(fields)), keys.clone(), 1, 65536).unwrap());
    let mut source = source_profile(Boundedness::Bounded);
    source.changes = ChangeMode::KeyedUpsert(keys.clone());
    let first = OfferedProfiles::new(
        bind_identity(ComponentType(11)),
        &config,
        &many,
        vec![source.clone()],
    )
    .unwrap();
    let mut encoded = Vec::new();
    source.encode_identity(&mut encoded).unwrap();
    assert_eq!(&encoded[13..29], &[255; 16]); // first key is full-width u128::MAX
    let mut sink = sink_profile(Commitment::RecoverableMarker);
    sink.changes = source.changes.clone();
    sink.prerequisites = (0..16)
        .map(|n| Requirement {
            name: n.to_string(),
            value: String::new(),
        })
        .collect();
    OfferedProfiles::new(bind_identity(ComponentType(11)), &config, &many, vec![sink]).unwrap();
    let mut reversed = keys.clone();
    reversed.reverse();
    source.changes = ChangeMode::KeyedUpsert(reversed);
    let other = OfferedProfiles::new(
        bind_identity(ComponentType(11)),
        &config,
        &many,
        vec![source.clone()],
    )
    .unwrap();
    assert_ne!(
        first.entries()[0].id(),
        other.entries()[0].id(),
        "key sequence is semantic, unlike prerequisite set order"
    );
    let mut duplicate = keys;
    duplicate[1] = duplicate[0];
    source.changes = ChangeMode::KeyedUpsert(duplicate);
    assert_eq!(
        OfferedProfiles::new(
            bind_identity(ComponentType(11)),
            &config,
            &many,
            vec![source]
        )
        .unwrap_err()
        .code(),
        InvalidCode::Schema
    );
}
